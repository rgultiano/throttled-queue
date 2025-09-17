class ThrottledQueue {
    /**
     * Author: @rgultiano
     * Description: An execution Queue that allows you to throttle the rate and concurrency tasks are executed
     * 
     * Important Note: Throttling is not perfect as this is a simpler implementation that uses setTimeout for it's timer.
     *   Since siteTimeout() is best effort, there can be sime drift in reset counts.
     * 
     * Usage:
     * # Create a new instance of the ThrottledQueue
     * const throttledQueue = new ThrottledQueue(request_limit, throttle_time_in_ms, max_concurrent_requests, show_warnings)
     * # request_limit is the maximum number of requests that can be executed at the same time
     * # throttle_time_in_ms is the time in milliseconds to wait before executing the next request
     * # max_concurrent_requests is the maximum number of concurrent requests that can be executed
     * # show_warnings is a boolean to enable/disable warning messages (default: false)
     * 
     * # Start the queue
     * throttledQueue.startQueue()
     * 
     * # Add a task to the queue
     * throttledQueue.addTask(task, error_callback)
     * # task is a function that will be executed
     * # error_callback is a function that will be executed if the task fails
     *
     * # Stop the queue
     * throttledQueue.stopQueue()
     * 
     */

    constructor(request_limit, throttle_time_in_ms, max_concurrent_requests, show_warnings = false){
        //craete a task queue
        this.task_queue = []
        this.request_limit = request_limit
        this.throttle_time = throttle_time_in_ms
        this.queue_processing = false
        this.queue_on = false
        this.process_count = 0
        this.max_concurrent_requests = max_concurrent_requests
        this.concurrent_requests = 0
        this.show_warnings = show_warnings
        this.resetTimer = null
    }

    async processTasks(){
        if(this.queue_processing)
            return
        this.queue_processing = true
        // if there are tasks
        // and max requests are not reached
        // and concurrency limit isn't reached
        while(
            this.task_queue.length > 0 && 
            this.process_count < this.request_limit && 
            this.concurrent_requests < this.max_concurrent_requests
        )
        {   
            this.process_count++
            // increment the count of tasks processed
            const queued_task = this.task_queue.shift()
            this.runConcurrentTask(queued_task)
        }
        
        this.queue_processing = false
        if(this.task_queue.length > 0){
            setTimeout(()=>this.processTasks(), 0)
        }
    }

    addTask(task, error_callback){
        const queued_task = { task, error_callback }
        this.task_queue.push(queued_task)
        if(this.queue_on)
            this.processTasks()
    }

    runConcurrentTask(queued_task){
       this.concurrent_requests++
       if(this.show_warnings && this.concurrent_requests > this.max_concurrent_requests) {
           console.log(`[WARNING] Concurrent requests exceeded limit: ${this.concurrent_requests}/${this.max_concurrent_requests}`)
       }
       setTimeout(()=>this.executeAsyncTask(queued_task), 0)
    }

    async executeAsyncTask(queued_task){
        try{
            await queued_task.task()
        }catch(error){
            if(queued_task.error_callback)
                queued_task.error_callback(error)
            else
                console.error(error)
        }finally{
           this.concurrent_requests--
        }
    }

    // start the queue - will kickoff the queue processing as well
    async startQueue(){
        this.queue_on = true
        this.countReset()
        this.processTasks()
    }

    // stop the queue - will gracefully wait for all tasks to complete
    async stopQueue(){
        while(this.show_warnings && this.task_queue.length > 0){
            console.log(`[WARNING] Queue is not empty, waiting for ${this.task_queue.length} tasks to complete`)
            await new Promise(resolve => setTimeout(resolve, 100))
        }
        this.queue_on = false
        if(this.resetTimer){
            clearTimeout(this.resetTimer)
             this.resetTimer = null
        }
    }

    // force stop the queue - will clear any tasks that are still in queue
    async forceStopQueue(){
        this.queue_on = false
        this.task_queue = []
        if(this.resetTimer){
            clearTimeout(this.resetTimer)
             this.resetTimer = null
        }
    }

    async countReset(){
        if(this.queue_on){
            this.process_count = 0
            // setTimeout isn't perfect as it's not gauranteed to run at that time, 
            // but this is close enough and inaccuracies would only extend the time winddow
            // which would keep the rate below the limit if they happen
            this.resetTimer = setTimeout(()=>this.countReset(), this.throttle_time)
        }
    }

}

module.exports = ThrottledQueue;