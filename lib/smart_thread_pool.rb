# frozen_string_literal: true

require_relative 'smart_thread_pool/worker_group'

# Пул с общей очередью задач и локальными очередями для вложенной работы.
class SmartThreadPool
  def initialize(min_threads: 1, max_threads: min_threads, parameter: 'Hello!',
                 on_error: ->(error) { warn error.full_message })
    @parameter = parameter
    @on_error = on_error
    @mutex = Mutex.new
    @idle = ConditionVariable.new
    @global = []
    @pending = 0 # Включает задачи в очередях и уже выполняющиеся задачи.
    @closed = false

    @mutex.synchronize do
      @workers = WorkerGroup.new(min_threads, max_threads, &method(:run_worker))
    end
  end

  def enqueue(state = nil, prefer_local: true, &action)
    raise ArgumentError, 'a block is required' unless action

    @mutex.synchronize do
      worker = @workers.current
      raise ClosedQueueError, 'pool is closed' if @closed && !worker

      job = [action, state]
      prefer_local && worker ? worker.local << job : enqueue_global(job)
      @pending += 1
    end
    nil
  end
  alias post enqueue

  def parallelism_level
    @mutex.synchronize { @workers.active_count }
  end

  def max_historical_parallelism_level
    @mutex.synchronize { @workers.peak }
  end

  def wait_idle(timeout: nil)
    deadline = now + timeout if timeout
    @mutex.synchronize do
      @workers.check_caller
      until @pending.zero?
        remaining = deadline - now if deadline
        break if remaining && remaining <= 0

        @idle.wait(@mutex, remaining)
      end
      @pending.zero?
    end
  end

  def shutdown
    threads = @mutex.synchronize do
      @workers.check_caller
      @closed = true
      @workers.wake_all
    end
    threads.each(&:join)
    nil
  end

  private

  def now
    Process.clock_gettime(Process::CLOCK_MONOTONIC)
  end

  def enqueue_global(job)
    @workers.expand_if_needed(@pending) unless @closed
    @global << job
    @workers.signal
  end

  def run_worker(worker)
    while (job = next_job(worker))
      execute(*job)
      finish_job
    end
  ensure
    @mutex.synchronize { @workers.remove_current }
  end

  def finish_job
    @mutex.synchronize do
      @pending -= 1
      return unless @pending.zero?

      @idle.broadcast
      @workers.wake_all if @closed
    end
  end

  def next_job(worker)
    @mutex.synchronize do
      while worker.local.empty? && @global.empty?
        return if @closed && @pending.zero?

        @workers.wait_for_work(worker, @mutex, closing: @closed)
      end
      worker.local.shift || @global.shift
    end
  end

  def execute(action, state)
    case action.arity
    when 0 then action.call
    when 2 then action.call(@parameter, state)
    else action.call(state)
    end
  rescue StandardError => e
    report_error(e)
  end

  def report_error(error)
    @on_error.call(error)
  rescue StandardError => e
    warn e.full_message
  end
end
