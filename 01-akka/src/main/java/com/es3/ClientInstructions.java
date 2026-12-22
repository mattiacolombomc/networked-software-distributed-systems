package com.es3;

import akka.actor.ActorRef;
import lombok.AllArgsConstructor;
import lombok.Data;

import java.util.List;

/**
 * Message main -> client: "here is the server, and here is what to do with it".
 *
 * The server's ActorRef travels INSIDE the message. This is the way the slides give
 * to let an actor know another one ("ActorRefs can be passed as part of messages
 * to inform other actors", slide "Send messages to actors"). The client has no
 * constructor arguments: it learns who the server is from this message.
 */
@Data
@AllArgsConstructor
public class ClientInstructions {
    private final ActorRef server;                    // whom the client must talk to
    private final List<ClientInstruction> instructions; // what to do, in order
}
