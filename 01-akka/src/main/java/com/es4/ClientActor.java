package com.es4;

import akka.actor.AbstractActor;
import akka.actor.ActorRef;
import akka.actor.Props;

/**
 * Client of the sleepy echo server (structure of the course examples, ex4):
 *  - learns the server from a ConfigMessage;
 *  - forwards every command it gets from the main (TextMessage, SleepMessage, WakeupMessage)
 *    to the server with self() as sender, so the echo comes back here;
 *  - prints the echoes.
 *
 * The SAME TextMessage class arrives from two different senders: from the main (a command to
 * forward) and from the server (an echo). They are told apart with sender(): the server's
 * ActorRef is known, the main sends with ActorRef.noSender().
 */
public class ClientActor extends AbstractActor {

    private ActorRef server;   // set by ConfigMessage

    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(ConfigMessage.class, this::onConfig)
                .match(TextMessage.class, this::onTextMessage)
                .match(SleepMessage.class, this::onControl)
                .match(WakeupMessage.class, this::onControl)
                .build();
    }

    void onConfig(ConfigMessage msg) {
        server = msg.getServer();
        System.out.println("[Client]: configured with server " + server.path().name());
    }

    void onTextMessage(TextMessage msg) {
        if (sender().equals(server)) {
            // echo coming back from the server
            System.out.println("[Client]: ECHO received -> " + msg.getMessage());
        } else {
            // command from the main: forward it, self() as sender so the server can reply to us
            System.out.println("[Client]: sending text '" + msg.getMessage() + "'");
            server.tell(msg, self());
        }
    }

    // Sleep / Wakeup are just rerouted to the server (prof's "reroute")
    void onControl(Object msg) {
        System.out.println("[Client]: rerouting " + msg.getClass().getSimpleName());
        server.tell(msg, self());
    }

    static Props props() {
        return Props.create(ClientActor.class);
    }
}
