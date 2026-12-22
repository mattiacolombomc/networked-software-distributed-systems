package com.es4;

import akka.actor.ActorRef;
import akka.actor.ActorSystem;

import java.io.IOException;

/**
 * Exercise 4 test. Expected echoes, in this order: A, B (awake), then after the wakeup C, D
 * (accumulated while sleeping, released together by unstashAll), then E (sent after the wakeup).
 */
public class Main {

    public static void main(String[] args) {
        final ActorSystem sys = ActorSystem.create("System");
        final ActorRef server = sys.actorOf(ServerActor.props(), "server");
        final ActorRef client = sys.actorOf(ClientActor.props(), "client");

        // wiring: the client learns who the server is
        client.tell(new ConfigMessage(server), ActorRef.noSender());

        client.tell(new TextMessage("A"), ActorRef.noSender());
        client.tell(new TextMessage("B"), ActorRef.noSender());
        client.tell(new SleepMessage(), ActorRef.noSender());
        client.tell(new TextMessage("C"), ActorRef.noSender());   // stashed
        client.tell(new TextMessage("D"), ActorRef.noSender());   // stashed
        client.tell(new WakeupMessage(), ActorRef.noSender());             // releases C, D
        client.tell(new TextMessage("E"), ActorRef.noSender());   // after C, D

        try {
            System.in.read();
        } catch (IOException e) {
            e.printStackTrace();
        }
        sys.terminate();
    }
}
