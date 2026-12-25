# frozen_string_literal: true

require 'minitest/autorun'
require 'open3'
require 'timeout'
require_relative '../lib/smart_thread_pool'

class SmartThreadPoolTest < Minitest::Test
  def teardown
    @pool&.shutdown
  end

  def test_local_fifo_precedes_global_fifo
    @pool = SmartThreadPool.new(min_threads: 1)
    order = []
    @pool.enqueue do
      @pool.enqueue(prefer_local: false) { order << 1 }
      @pool.enqueue { order << 2 }
      @pool.enqueue { order << 3 }
      @pool.enqueue(prefer_local: false) { order << 4 }
    end

    assert @pool.wait_idle(timeout: 2)
    assert_equal [2, 3, 1, 4], order
  end

  def test_block_signatures_and_post
    @pool = SmartThreadPool.new(min_threads: 1)
    results = []
    @pool.enqueue(&-> { results << :zero })
    @pool.post(42) { |state| results << state }
    @pool.enqueue(7) { |parameter, state| results << [parameter, state] }

    @pool.shutdown
    assert_equal [:zero, 42, ['Hello!', 7]], results
    assert_equal 0, @pool.parallelism_level
    assert_raises(ClosedQueueError) { @pool.enqueue {} }
  end

  def test_shutdown_drains_nested_work
    @pool = SmartThreadPool.new(min_threads: 3)
    assert_equal 3, @pool.parallelism_level
    results = Queue.new
    producers = 4.times.map do |i|
      Thread.new do
        100.times do |j|
          @pool.enqueue(i * 100 + j) { |state| @pool.enqueue { results << state } }
        end
      end
    end
    producers.each(&:value)
    @pool.shutdown

    assert_equal 400, results.size
    assert_equal (0...400).to_a, Array.new(400) { results.pop(true) }.sort
    assert_equal 3, @pool.max_historical_parallelism_level
  end

  def test_enqueue_from_another_pool_uses_the_target_pool
    @pool = SmartThreadPool.new(min_threads: 1)
    other = SmartThreadPool.new(min_threads: 1, parameter: :other)
    results = Queue.new
    @pool.enqueue do
      results << Thread.current
      other.enqueue { |parameter, _| results << [Thread.current, parameter] }
    end
    @pool.shutdown
    other.shutdown
    source = results.pop(true)
    target, parameter = results.pop(true)
    refute_same source, target
    assert_equal :other, parameter
  ensure
    other&.shutdown
  end

  def test_error_does_not_terminate_worker
    errors = Queue.new
    @pool = SmartThreadPool.new(min_threads: 1, on_error: ->(error) { errors << error })
    @pool.enqueue { raise 'failed' }
    @pool.enqueue { @pool.wait_idle }
    @pool.enqueue { errors << :done }

    assert @pool.wait_idle(timeout: 2)
    assert_equal 'failed', errors.pop(true).message
    assert_instance_of ThreadError, errors.pop(true)
    assert_equal :done, errors.pop(true)
  end

  def test_failure_in_error_handler_does_not_leave_pool_busy
    done = Queue.new
    @pool = SmartThreadPool.new(on_error: ->(_) { raise 'handler failed' })
    _, warnings = capture_io do
      @pool.enqueue { raise 'task failed' }
      @pool.enqueue { done << true }
      assert @pool.wait_idle(timeout: 0.5)
    end
    assert_includes warnings, 'handler failed'
    assert done.pop(true)
  end

  def test_invalid_thread_counts
    assert_raises(ArgumentError) { SmartThreadPool.new(min_threads: 0) }
    assert_raises(ArgumentError) { SmartThreadPool.new(min_threads: 2, max_threads: 1) }
  end

  def test_same_threads_sleep_between_batches_and_wake_for_more_work
    @pool = SmartThreadPool.new(min_threads: 4)
    first = run_batch(4)
    assert_equal 4, first.uniq.size
    Timeout.timeout(2) { Thread.pass until first.all? { |thread| thread.status == 'sleep' } }
    second = run_batch(4)
    assert_equal first.sort_by(&:object_id), second.sort_by(&:object_id)
    @pool.shutdown
    assert first.none?(&:alive?)
  end

  def test_wait_idle_includes_running_tasks_even_if_queue_is_empty
    @pool = SmartThreadPool.new
    started = Queue.new
    release = Queue.new
    @pool.enqueue do
      started << true
      release.pop
    end
    assert started.pop(timeout: 2)
    refute @pool.wait_idle(timeout: 0.01)
    release << true
    assert @pool.wait_idle(timeout: 2)
  ensure
    release&.close
  end

  def test_demo_runs_a_million_jobs
    path = File.expand_path('../main.rb', __dir__)
    output, status = Open3.capture2e(RbConfig.ruby, path, '4')
    assert status.success?, output
    assert_includes output, 'Выполнено 1000000 из 1000000'
    assert_includes output, '500000500000'
  end

  def test_extra_workers_are_parked_and_reused_within_the_limit
    @pool = SmartThreadPool.new(min_threads: 1, max_threads: 3)
    assert_equal 1, @pool.parallelism_level
    first = run_batch(3)
    Timeout.timeout(2) { Thread.pass until @pool.parallelism_level == 1 }
    second = run_batch(3)
    assert_equal first.sort_by(&:object_id), second.sort_by(&:object_id)
    assert_equal 3, @pool.max_historical_parallelism_level
    @pool.shutdown
    assert first.none?(&:alive?)
  end

  def test_default_size_stays_fixed_under_load
    @pool = SmartThreadPool.new(min_threads: 2)
    release = Queue.new
    20.times { @pool.enqueue { release.pop } }
    assert_equal 2, @pool.parallelism_level
    release.close
    assert @pool.wait_idle(timeout: 2)
    assert_equal 2, @pool.max_historical_parallelism_level
  ensure
    release&.close
  end

  private

  def run_batch(size)
    started = Queue.new
    release = Queue.new
    size.times do
      @pool.enqueue do
        started << Thread.current
        release.pop
      end
    end
    threads = Array.new(size) { started.pop(timeout: 2) }
    refute_includes threads, nil
    release.close
    assert @pool.wait_idle(timeout: 2)
    threads
  ensure
    release&.close
  end
end
