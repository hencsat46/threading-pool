# frozen_string_literal: true

require_relative 'lib/thread_pool'

TASK_COUNT = 1_000_000
pool = ThreadPool.new(Integer(ARGV.fetch(0, '4')))
completed = 0
mutex = Mutex.new

task = proc { mutex.synchronize { completed += 1 } }
TASK_COUNT.times { pool.enqueue(&task) }

pool.shutdown
puts "Выполнено #{completed} из #{TASK_COUNT} задач"
