package com.es3;

import akka.actor.AbstractActor;
import akka.actor.Props;

import java.util.HashMap;
import java.util.Map;

/**
 * Server actor: keeps the contact list (name -> email) as its internal state.
 *
 * Slide "Example": the state lives inside the actor and "messages are processed
 * atomically, as if the entire processing of a message was executed in a synchronized
 * method". So many clients can send PutMsg concurrently and the HashMap needs no lock.
 *
 * The server keeps NO reference to its clients: when it must answer a GetMsg it uses
 * sender(), the ActorRef that came with the message (slide "Replying to messages").
 */
public class MessageServerActor extends AbstractActor {

    private final Map<String, String> addressBook;   // the actor's state

    public MessageServerActor() {
        this.addressBook = new HashMap<>();
    }

    // Two match clauses, one per message type the server accepts (exercise text).
    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(PutMsg.class, this::onPutMessage)
                .match(GetMsg.class, this::onGetMessage)
                .build();
    }

    // PutMsg: update the state, no reply expected.
    void onPutMessage(PutMsg msg) {
        addressBook.put(msg.getName(), msg.getEmail());
        System.out.println("Server: added " + msg.getName() + " // " + msg.getEmail());
    }

    // GetMsg: look up and reply to whoever asked.
    // ASK PATTERN: when a client request must be replied by EXACTLY by exactly one message
    void onGetMessage(GetMsg msg) {
        String email = addressBook.get(msg.getName());
        GetMsgReply reply = new GetMsgReply(msg.getName(), email, email != null);
        System.out.println("Server: lookup " + msg.getName() + (email != null ? " -> " + email : " (not found)"));
        // Exactly the slide's line: sender() = ActorRef of who sent this GetMsg (the client,
        // because it passed self() as sender); self() = our ActorRef, as sender of the reply.
        sender().tell(reply, self());
    }

    // Same pattern as the client: the Props recipe returned by a static method.
    static Props props() {
        return Props.create(MessageServerActor.class);
    }

}
