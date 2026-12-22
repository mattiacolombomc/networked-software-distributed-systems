package com.es5;

import akka.actor.ActorRef;
import lombok.AllArgsConstructor;
import lombok.Data;

import java.util.List;

/**
 * Message main -> client: the server to talk to and the list of things to do, same as es3.
 * An ActorRef is an ordinary object and can travel inside a message: this is how the client,
 * which has no constructor arguments, learns who the server is.
 */
@Data
@AllArgsConstructor
public class ClientInstructions {
    private final ActorRef server;                      // whom the client must talk to
    private final List<ClientInstruction> instructions; // what to do, in order
}
