# Executor_Reactor-interaction.mermaid
```mermaid
sequenceDiagram
    participant E as Executor Thread
    participant U as UdpSocket (Future)
    participant R as Reactor Thread (mio::Poll)
    participant RM as Reactor::statuses (HashMap)

    Note over E, U: Task is running
    U->>R: 1. Register socket (Token)
    
    loop Poll Logic
        E->>U: 2. .poll() / recv_from()
        U->>U: 3. Try OS Read (WouldBlock)
        U->>RM: 4. Reactor::poll(Token, Waker)
        RM-->>U: Store Waker in Map
        U-->>E: return Poll::Pending
        Note over E: Executor moves to next Task
    end

    Note over R: OS signals I/O Ready
    R->>R: 5. mio::poll() returns Event(Token)
    R->>RM: 6. Lookup Waker by Token
    RM-->>R: Found Waker
    R->>E: 7. Waker::wake() (Sends Task to ready_queue)
    
    Note over E: Task is back in ready_queue
    E->>U: 8. .poll() / recv_from() again
    U->>U: 9. Try OS Read (Success)
    U-->>E: return Poll::Ready(Ok)
```