package com.es5;

import akka.actor.AbstractActor;
import akka.actor.Props;

import java.util.HashMap;
import java.util.Map;

/**
 * Server actor: owns the contact list (name -> email).
 *
 * Same as es3, plus the failure on "Fail!" and two lifecycle hooks that print when the
 * actor is restarted. The server does not know it has a supervisor: nothing here refers
 * to SuperVisorActor.
 *
 * The HashMap needs no synchronization because Akka runs one message handler at a time
 * per actor. The server keeps no reference to its clients: when it answers a GetMsg it
 * replies to sender(), the ActorRef that arrived with that message.
 */
public class MessageServerActor extends AbstractActor {

    private final Map<String, String> addressBook;   // the actor's state

    public MessageServerActor() {
        this.addressBook = new HashMap<>();
    }

    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(PutMsg.class, this::onPutMessage)
                .match(GetMsg.class, this::onGetMessage)
                .build();
    }

    /*
     * PutMsg: add the entry. No reply.
     *
     * On name "Fail!" the handler throws. The exception leaves the handler, Akka catches it,
     * suspends this actor and asks its parent (SuperVisorActor) for a decision:
     *   resume()  same object, addressBook kept, this PutMsg dropped, next message processed
     *   restart() new object built by the constructor, addressBook empty, mailbox kept
     *   stop()    actor gone, later messages end up in dead letters
     * Exception is a checked type, so the handler declares "throws Exception".
     */
    void onPutMessage(PutMsg msg) throws Exception {
        if (msg.getName().equals("Fail!")) {
            throw new Exception("Failing on purpose");
        }
        addressBook.put(msg.getName(), msg.getEmail());
        System.out.println("Server: added " + msg.getName() + " // " + msg.getEmail());
    }

    // These two run only when the supervisor restarts the actor: preRestart on the old
    // object, postRestart on the new one. With resume() neither is called, so the console
    // tells you which decision was applied.
    @Override
    public void preRestart(Throwable reason, java.util.Optional<Object> message) {
        System.out.println("Server: preRestart (old instance, addressBook had " + addressBook.size() + " entries)");
    }

    @Override
    public void postRestart(Throwable reason) {
        System.out.println("Server: postRestart (new instance, addressBook is empty)");
    }

    // GetMsg: look the name up and reply to whoever asked.
    void onGetMessage(GetMsg msg) {
        String email = addressBook.get(msg.getName());
        GetMsgReply reply = new GetMsgReply(msg.getName(), email, email != null);
        System.out.println("Server: lookup " + msg.getName() + (email != null ? " -> " + email : " (not found)"));
        // sender() is the client, because the client sent the GetMsg with self() as sender.
        sender().tell(reply, self());
    }

    static Props props() {
        return Props.create(MessageServerActor.class);
    }

}
