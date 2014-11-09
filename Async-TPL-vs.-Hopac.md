A playground to show how Hopac could replace Asycn/TPL
================================


AutoResetEvent
-----------------------

AutoResetEvent could be implemented via TPL
```
type AsyncAutoResetEvent () =
    //http://blogs.msdn.com/b/pfxteam/archive/2012/02/11/10266923.aspx
    static let mutable s_completed = Task.FromResult(true)
    let m_waits = new Queue<TaskCompletionSource<bool>>()
    let mutable m_signaled = false

    member this.WaitAsync(timeout:int) = 
        Monitor.Enter(m_waits)
        try
            if m_signaled then
                m_signaled <- false
                s_completed
            else
                let ct = new CancellationTokenSource(timeout)
                let tcs = new TaskCompletionSource<bool>()
                ct.Token.Register(Action(fun _ -> tcs.TrySetResult(false) |> ignore)) |> ignore
                m_waits.Enqueue(tcs)
                tcs.Task
        finally
            Monitor.Exit(m_waits)

    member this.Set() = 
        let mutable toRelease = Unchecked.defaultof<TaskCompletionSource<bool>>
        Monitor.Enter(m_waits)
        try
            if m_waits.Count > 0 then
                toRelease <- m_waits.Dequeue() 
            else 
                if not m_signaled then m_signaled <- true
            if toRelease <> null then toRelease.TrySetResult(true) |> ignore
        finally
            Monitor.Exit(m_waits)
```

With Hopac, AutoResetEvent is just a channel `Ch<unit>`.

```
/// <summary>
/// Hopac's channels by themselves are more advanced AutoResetEvent, we could pass values
/// via channels
/// </summary>
type HopacAutoResetEvent (initialState : bool) =
    // We will wait on take, and set with send
    let setChannel : Ch<unit> = ch()
    do if initialState then start <| Ch.send setChannel ()
    new() = HopacAutoResetEvent(false)
    member this.WaitAsync(timeout:int) : Job<bool> = 
            let timedOut : Alt<bool> = 
                ((float timeout) 
                |> TimeSpan.FromMilliseconds 
                |> Timer.Global.timeOut
                ) >>=? fun () -> Job.result false
            let signaled = Ch.Alt.take setChannel >>=? fun () -> Job.result true
            signaled <|> timedOut
    member this.Set() : Job<unit> = Ch.send setChannel ()
```

**AutoResetEvents could be directly replaced by Hopac's channels.**


***

ManualResetEvent
-----------------------

TPL version

```
type AsyncManualResetEvent () =
    //http://blogs.msdn.com/b/pfxteam/archive/2012/02/11/10266920.aspx
    [<VolatileFieldAttribute>]
    let mutable m_tcs = TaskCompletionSource<bool>()

    member this.WaitAsync() = m_tcs.Task
    member this.Set() = m_tcs.TrySetResult(true)
    member this.Reset() =
            let rec loop () =
                let tcs = m_tcs
                if not tcs.Task.IsCompleted || 
                    Interlocked.CompareExchange(&m_tcs, new TaskCompletionSource<bool>(), tcs) = tcs then
                    ()
                else
                    loop()
            loop ()
```

Hopac version could look like this (late night first attempt), however this could be very wrong.

```
/// <summary>
/// TODO Rethink, this could be very wrong
/// </summary>
type HopacManualResetEvent (initialState : bool) =
    //http://blogs.msdn.com/b/pfxteam/archive/2012/02/11/10266920.aspx
    [<VolatileFieldAttribute>]
    let mutable state : ref<bool> = ref initialState
    let setChannel : Ch<bool> = ch()
    new() = HopacManualResetEvent(false)

    member this.Wait() : Job<bool> =
        let rec loop () = 
            job {
                if !state then return true 
                else 
                    let! res = (Ch.take setChannel)
                    if res then return true
                    else return! loop()
            }
        loop ()

    member this.Set() : Job<unit> = 
        (Ch.Try.give setChannel true)   // there could be no takers
        |>> (fun _ -> state := true )   // in any case we set the state
        >>% ()                          // and return unit

    member this.Reset() : Job<unit> = 
        (Ch.Try.give setChannel false)  // if there are takers, res in loop() will be false and loop will iterate
        |>> (fun _ -> state := false )  // in any case we set the state
        >>% ()
```
