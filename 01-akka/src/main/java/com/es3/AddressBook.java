package com.es3;

import akka.actor.ActorRef;
import akka.actor.ActorSystem;

import java.io.IOException;
import java.util.Arrays;

/**
 * Exercise 3 main, built only with the primitives of the slides:
 *   ActorSystem.create  ->  actorOf(Props, name)  ->  tell(msg, sender)
 *
 * The main is not an actor: it creates the two actors, tells the client who the server
 * is (inside a message) and what to do, then waits. From that point on everything
 * happens between the actors, asynchronously.
 */
public class AddressBook {

    public static void main(String[] args) {

        // 1. The ActorSystem: the container that runs all the actors (slide "Create actors").
        final ActorSystem sys = ActorSystem.create("System");

        // 2. actorOf(Props, name): the system instantiates the actor described by the Props,
        //    gives it a mailbox and the address /user/<name>, and returns its ActorRef.
        //    The ActorRef is the ONLY handle we get: the actor object itself is never exposed.
        final ActorRef server = sys.actorOf(MessageServerActor.props(), "server");
        final ActorRef client = sys.actorOf(MessageClientActor.props(), "client");

        // 3. Kick-off. This message goes from the MAIN to the CLIENT (not to the server).
        //    It carries (a) the server's ActorRef, so the client knows whom to talk to
        //    ("ActorRefs can be passed as part of messages"), and (b) the list of things
        //    the client has to do, in order. The client then sends the server one PutMsg
        //    or GetMsg per entry. The main never talks to the server directly.
        //
        //    Sender = ActorRef.noSender() because the main is not an actor: it has no
        //    ActorRef, so there is nothing to reply to. Inside actors, use self() instead.
        client.tell(new ClientInstructions(server, Arrays.asList(
                new ClientInstruction(ClientInstruction.PUT, "mattia", "mattia@example.org"),  // add contact
                new ClientInstruction(ClientInstruction.PUT, "luca", "luca@example.org"),   // add contact
                new ClientInstruction(ClientInstruction.GET, "mattia", null),       // lookup -> found
                new ClientInstruction(ClientInstruction.GET, "alessandro", null))), // lookup -> not found
            ActorRef.noSender());

        // tell() returns immediately: keep the JVM alive until the actors are done
        // (same trick as the course's Counter example), then shut the system down.
        try {
            System.in.read();
        } catch (IOException e) {
            e.printStackTrace();
        }
        sys.terminate();
    }

}
