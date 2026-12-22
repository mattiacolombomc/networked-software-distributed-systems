package com.es5;

import akka.actor.AbstractActor;
import akka.actor.ActorRef;
import akka.actor.Props;

/**
 * Client actor, unchanged from es3.
 *
 * It receives one ClientInstructions message from the main, which carries the server's
 * ActorRef and the list of things to do. For each instruction it sends the server a PutMsg
 * or a GetMsg, always with self() as sender, so the server's reply comes back to this
 * actor's mailbox and is handled by onGetMsgReply.
 */
public class MessageClientActor extends AbstractActor {

    // Set when ClientInstructions arrives. Only this actor's handlers touch it.
    private ActorRef server;

    // Akka tries the clauses in order and runs the first one whose class matches.
    // A message that matches none is discarded.
    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(ClientInstructions.class, this::onClientInstructions) // from the main
                .match(GetMsgReply.class, this::onGetMsgReply)               // from the server
                .build();
    }

    void onClientInstructions(ClientInstructions msg) {
        server = msg.getServer();
        for (ClientInstruction instruction : msg.getInstructions()) {
            if (instruction.getInstructionType() == ClientInstruction.PUT) {
                // tell() returns immediately. self() as sender tells the server who wrote.
                server.tell(new PutMsg(instruction.getName(), instruction.getEmail()), self());
            } else if (instruction.getInstructionType() == ClientInstruction.GET) {
                // The server answers with sender().tell(reply, self()); its sender() is this self().
                server.tell(new GetMsg(instruction.getName()), self());
            }
        }
    }

    // The reply is an ordinary message in our mailbox, with its own match clause above.
    void onGetMsgReply(GetMsgReply reply) {
        if (reply.isFound()) {
            System.out.println("Client: " + reply.getName() + " -> " + reply.getEmail());
        } else {
            System.out.println("Client: " + reply.getName() + " not found");
        }
    }

    /*
     * Props describes an actor to build: the class and, if any, the constructor arguments.
     * It does not build anything by itself; actorOf() does, inside the ActorSystem. We never
     * call "new" on an actor class: an object built that way would have no mailbox and no
     * address. Keeping the Props in a static method lets the main write
     * MessageClientActor.props() without knowing what the constructor needs.
     */
    static Props props() {
        return Props.create(MessageClientActor.class);
    }
}
