# nats

A client for NATS and JetStream for Foundation programs. It needs no other library than OpenSSL for TLS.

- `At`, `SecureAt` and `FromAddress` make the settings: a user and a password, or a token.
- `Open` connects. The client has a `Handle` to ask things and `Events` to read what comes.
- `Publish` sends a message, `Subscribe` listens to a subject with the wildcards `*` and `>`, alone or in a group that shares the
  messages.
- `Request` sends a message and waits for the answer. It fails at once when nobody is there to answer.
- `MakeStream` keeps the messages of some subjects. `Store` publishes and waits until the stream has the message, and with an id it
  is taken only once.
- `MakeConsumer` and `Fetch` take messages out of a stream. `Done`, `Again`, `Working` and `Never` tell what became of each.
- `MakeBucket` makes a store of keys and values with `Get`, `Put`, `Delete`, and `Replace`, which changes a value only if nobody
  else did in the meantime.

A lost connection comes back by itself, also to another server of the same cluster, and so do the subscriptions. `Events` tells
both. Questions that were open then fail, and `Publish` waits. What others publish in the meantime is lost, unless a stream keeps
it.

When nobody takes the events, the client stops reading, and the server ends the connection after a while. Only while somebody
waits for an answer it reads on, and keeps the events in memory.

Keys of accounts (`nkey` and credentials files) are not there yet.

## Use

```
dependency nats ^0.1.0 registry foundation
dependency octets ^0.1.2 registry foundation
```

```foundation
import nats
import octets
import std.time

fn main() i32 {
    const opening = nats.Open(nats.At("localhost"))
    const client = $opening.wait() else reason {
        print(nats.Reason(reason))
        return 1
    }
    const nats.Client { Handle Events Running } = client
    const working = spawn work(Handle.Clone())
    const worked = $working.wait()
    match worked {
        Ok: {}
        Err(reason): print(nats.Reason(reason))
    }
    0
}

task work($handle nats.Handle) Result<void, nats.Error> {
    const making = handle.MakeStream(nats.NewStream("ORDERS", "orders.>"))
    const made = $making.wait()
    const _made = made else reason {
        return .Err(reason)
    }
    const order = nats.NewMessage("orders.new", octets.FromText("tea"))
    const storing = handle.Store(order, "order-1")
    const stored = $storing.wait()
    const _stored = stored else reason {
        return .Err(reason)
    }
    const naming = handle.MakeConsumer("ORDERS", nats.NewConsumer("kitchen"))
    const named = $naming.wait()
    named else reason {
        return .Err(reason)
    }
    const fetching = handle.Fetch("ORDERS", "kitchen", 1, time.Seconds(5))
    const fetched = $fetching.wait()
    const found = fetched else reason {
        return .Err(reason)
    }
    var orders = found
    const first = orders.Pop() else {
        return .Ok
    }
    print(first.Message.Subject)
    const telling = handle.Done(first)
    const told = $telling.wait()
    told
}
```

## License

MIT OR Apache-2.0.
