# frozen_string_literal: true

class SmartThreadPool
  # Управляет созданием, парковкой и пробуждением потоков под мьютексом пула.
  class WorkerGroup
    Worker = Struct.new(:local, :resume, :parked)
    private_constant :Worker

    attr_reader :peak

    def initialize(min_threads, max_threads, &run)
      validate_limits(min_threads, max_threads)
      @min_threads = min_threads
      @max_threads = max_threads
      @run = run
      @threads = {}
      @parked = []
      @work = ConditionVariable.new
      @peak = 0
      min_threads.times { start_worker }
    end

    def current
      @threads[Thread.current]
    end

    def check_caller
      raise ThreadError, 'a worker cannot wait for its own pool' if current
    end

    def remove_current
      @threads.delete(Thread.current)
    end

    def active_count
      @threads.size - @parked.size
    end

    def expand_if_needed(pending)
      return if active_count >= @max_threads || pending < active_count

      @parked.empty? ? start_worker : resume_worker
    end

    def wait_for_work(worker, mutex, closing:)
      return @work.wait(mutex) if closing || active_count <= @min_threads

      worker.parked = true
      @parked << worker
      worker.resume.wait(mutex) while worker.parked
    end

    def signal
      @work.signal
    end

    def wake_all
      resume_worker until @parked.empty?
      @work.broadcast
      @threads.keys
    end

    private

    def validate_limits(min_threads, max_threads)
      return if min_threads.is_a?(Integer) && max_threads.is_a?(Integer) && min_threads.between?(1, max_threads)

      raise ArgumentError, 'expected 1 <= min_threads <= max_threads'
    end

    def resume_worker
      worker = @parked.pop
      worker.parked = false
      worker.resume.signal
    end

    def start_worker
      worker = Worker.new([], ConditionVariable.new, false)
      thread = Thread.new(worker, &@run)
      @threads[thread] = worker
      @peak = [@peak, @threads.size].max
    end
  end
  private_constant :WorkerGroup
end
