package com.es5;

import static akka.pattern.Patterns.ask;
import static java.util.concurrent.TimeUnit.SECONDS;

import akka.actor.ActorRef;
import akka.actor.ActorSystem;

import java.io.IOException;
import java.util.Arrays;
import java.util.concurrent.TimeoutException;

/**
 * Exercise 5 main. Same as es3 with one difference: the server is created by the supervisor,
 * not by the main. The actor that calls actorOf() is the parent, and the parent is the one
 * Akka asks when a child throws, so to have SuperVisorActor decide what happens on "Fail!"
 * the server has to be born inside it.
 *
 * Actor tree at runtime:
 *   /user
 *    |-- supervisor
 *    |     '-- server     child of the supervisor, so supervised by it
 *    '-- client           child of the root, nobody needs to supervise it
 *
 * Message flow, unchanged from es3: main -> client (ClientInstructions),
 * client -> server (PutMsg, GetMsg), server -> client (GetMsgReply).
 * The client never talks to the supervisor.
 *
 * Same structure as the main of the course example for this exercise, with our class names.
 */
public class AddressBook {

    public static void main(String[] args) {

        final ActorSystem sys = ActorSystem.create("System");

        // Supervisor and client are created by the main, as in es3.
        final ActorRef supervisor = sys.actorOf(SuperVisorActor.props(), "supervisor");
        final ActorRef client = sys.actorOf(MessageClientActor.props(), "client");

        // The server must be created by the supervisor. We cannot call a method on an actor,
        // only send it a message, so we send the supervisor the server's Props (class to
        // build) and it replies with the ActorRef of the child it created.
        //
        // ask() is a tell() that also gives us the reply. The main is not an actor and has no
        // mailbox, so Akka returns a Future: an empty box that the reply will fill. result()
        // blocks until the box is filled or the 5 s expire. The box is typed Object because
        // Akka does not know what the supervisor will answer, hence the cast to ActorRef.
        final ActorRef server;
        try {
            scala.concurrent.duration.Duration timeout = scala.concurrent.duration.Duration.create(5, SECONDS);
            scala.concurrent.Future<Object> waitingForServer = ask(supervisor, MessageServerActor.props(), 5000);
            server = (ActorRef) waitingForServer.result(timeout, null);   // Future<Object> -> cast
        } catch (TimeoutException | InterruptedException e) {
            e.printStackTrace();
            sys.terminate();
            return;
        }

        // From here on it is es3. Test: fill the book, check it, make the server fail, check
        // again. The last GetMsg is the proof: found with resume(), not found with restart().
        client.tell(new ClientInstructions(server, Arrays.asList(
                new ClientInstruction(ClientInstruction.PUT, "mattia", "mattia@example.org"),
                new ClientInstruction(ClientInstruction.PUT, "luca", "luca@example.org"),
                new ClientInstruction(ClientInstruction.GET, "mattia", null),          // found
                new ClientInstruction(ClientInstruction.PUT, "Fail!", "none"),         // server throws here
                new ClientInstruction(ClientInstruction.PUT, "afterFail", "after@fail.ed"),
                new ClientInstruction(ClientInstruction.GET, "luca", null))),          // resume: found, restart: not found
            ActorRef.noSender());

        // tell() returns at once: keep the JVM alive until the actors are done.
        try {
            System.in.read();
        } catch (IOException e) {
            e.printStackTrace();
        }
        sys.terminate();
    }
}
