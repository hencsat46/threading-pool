# frozen_string_literal: true

require_relative 'lib/smart_thread_pool'

TASK_COUNT = 1_000_000

threads = Integer(ARGV.fetch(0, '4'), 10, exception: false)
abort 'Укажите положительное целое число потоков, например ruby main.rb 4' unless threads&.positive?

pool = SmartThreadPool.new(min_threads: threads)
begin
  completed = 0
  sum = 0
  lock = Mutex.new
  task = lambda do |number|
    lock.synchronize do
      completed += 1
      sum += number
    end
  end

  started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
  1.upto(TASK_COUNT) { |number| pool.enqueue(number, &task) }
  pool.wait_idle
  elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - started

  puts "Потоков в пуле — #{pool.parallelism_level}"
  puts "Выполнено #{completed} из #{TASK_COUNT} задач"
  puts "Сумма чисел от 1 до #{TASK_COUNT} равна #{sum}"
  printf "Время выполнения — %.3f с\n", elapsed

  unless completed == TASK_COUNT && sum == TASK_COUNT * (TASK_COUNT + 1) / 2
    abort 'Количество выполненных задач или сумма не совпали с ожидаемыми'
  end
ensure
  pool.shutdown
end
