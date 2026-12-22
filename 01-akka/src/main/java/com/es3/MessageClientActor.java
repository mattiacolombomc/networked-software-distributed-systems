package com.es3;

import akka.actor.AbstractActor;
import akka.actor.ActorRef;
import akka.actor.Props;

/**
 * Client actor (slides: "Create actors" / "Send messages to actors" / "Replying to messages").
 *
 *  - extends AbstractActor: the slide's "easiest way to define a new type of actor".
 *  - createReceive(): the only method we MUST define; it says how each message is processed.
 *  - the client learns the server's ActorRef from the ClientInstructions message, then uses
 *    it with tell(); for every GetMsg it passes self() as sender, so the server can reply
 *    with sender().tell(...) and the GetMsgReply lands in this actor's mailbox.
 */
public class MessageClientActor extends AbstractActor {

    // Internal state of the actor. Set when the first ClientInstructions arrives.
    // Only this actor touches it, inside its own message handlers: no locks needed.
    private ActorRef server;

    /**
     * createReceive() returns a Receive: an ordered list of match clauses
     * (slide "Mailbox semantics"). For each incoming message Akka scans the clauses in
     * order and runs the method of the FIRST one whose class matches; if none matches,
     * the message is discarded.
     */
    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(ClientInstructions.class, this::onClientInstructions) // from the main
                .match(GetMsgReply.class, this::onGetMsgReply)               // from the server
                .build();
    }

    void onClientInstructions(ClientInstructions msg) {
        // Take the server's reference out of the messages and keep it as state.
        server = msg.getServer();

        for (ClientInstruction instruction : msg.getInstructions()) {
            if (instruction.getInstructionType() == ClientInstruction.PUT) {
                // tell(message, sender): asynchronous send, returns immediately.
                // self() = my own ActorRef, so the server knows who wrote to it.
                server.tell(new PutMsg(instruction.getName(), instruction.getEmail()), self());
            } else if (instruction.getInstructionType() == ClientInstruction.GET) {
                // For a GetMsg we expect a reply: the server will do sender().tell(reply, self()),
                // and sender() on the server side is exactly the self() we pass here.
                server.tell(new GetMsg(instruction.getName()), self());
            }
        }
    }

    // The reply is just another message in our mailbox, handled by its own match clause.
    void onGetMsgReply(GetMsgReply reply) {
        if (reply.isFound()) {
            System.out.println("Client: " + reply.getName() + " -> " + reply.getEmail());
        } else {
            System.out.println("Client: " + reply.getName() + " not found");
        }
    }

    /**
     * Props = "property object that defines the class of the actor" (slide "Create actors").
     * Props.create(MessageClientActor.class) does NOT create the actor: it is a recipe that
     * the ActorSystem uses later, inside actorOf(), to instantiate the actor itself.
     * We never call "new MessageClientActor()" by hand: an actor built with "new" would have
     * no mailbox and no address. As the slide says, the Props is "often created and returned
     * within a static method of the actor class": this is that static method.
     */
    static Props props() {
        return Props.create(MessageClientActor.class);
    }

}
