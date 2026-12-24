# frozen_string_literal: true

class ThreadPool
  def initialize(size)
    raise ArgumentError, 'Число потоков должно быть положительным' unless size.positive?

    @tasks = Queue.new
    @threads = Array.new(size) do
      Thread.new do
        while (task = @tasks.pop)
          task.call
        end
      end
    end
  end

  def enqueue(&task)
    raise ArgumentError, 'Передайте задачу блоком' unless task

    @tasks << task
  end

  def shutdown
    @tasks.close
    @threads.each(&:join)
  end
end
