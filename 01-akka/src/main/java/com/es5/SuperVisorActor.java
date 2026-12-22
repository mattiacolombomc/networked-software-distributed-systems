package com.es5;

import akka.actor.*;
import akka.japi.pf.DeciderBuilder;

import java.time.Duration;   // the strategy wants java.time.Duration, not the Scala one

/**
 * Supervisor of the address-book server.
 *
 * In Akka the actor that calls actorOf() becomes the parent of the new actor, and the parent
 * is the one Akka asks when a child throws an Exception. So this class does two things:
 *
 *   1. it creates the server as its own child, with getContext().actorOf(...). If the main
 *      created the server with sys.actorOf(...), the parent would be Akka's root actor and
 *      this class would never be consulted;
 *   2. it answers the question "a child threw, what now?" with the strategy below.
 *
 * It takes no part in the normal traffic: the client keeps sending PutMsg and GetMsg to the
 * server exactly as in es3, and the server keeps replying to the client. The supervisor is
 * contacted once by the main (to create the server) and then only by Akka, when the server
 * throws.
 *
 * Same shape as the supervisor of the course fault-tolerance example.
 */
public class SuperVisorActor extends AbstractActor {

    /*
     * What to do when a child throws.
     *
     *   OneForOneStrategy        apply the decision only to the child that failed
     *                            (AllForOneStrategy would apply it to every child)
     *
     *   1, Duration.ofMinutes(1) at most one restart per minute; one more failure in the
     *                            window and the child is stopped instead
     *
     *   match(Exception.class)   which exceptions this rule covers: here all of them
     *
     * The decision itself is resume(): the same server object stays alive, its HashMap is
     * untouched, the PutMsg that caused the failure is dropped and the next message in the
     * mailbox is processed. Change it to restart() and run again: Akka builds a new server
     * from the constructor, the HashMap starts empty, and the last GetMsg prints "not found".
     * The mailbox survives in both cases, so no message is lost except the faulty one.
     */
    private static SupervisorStrategy strategy =
            new OneForOneStrategy(
                    1,
                    Duration.ofMinutes(1),
                    DeciderBuilder.match(Exception.class, e -> SupervisorStrategy.resume()) // .restart() will empty the AddressBook
                            .build());

    // Akka calls this on the parent each time a child throws.
    @Override
    public SupervisorStrategy supervisorStrategy() {
        return strategy;
    }

    /*
     * The only message this actor understands is a Props, the description of an actor to
     * build (class plus constructor arguments). The main sends it with ask(), meaning
     * "create this actor as your child and send me its ActorRef".
     *
     *   getContext().actorOf(props)   builds the child here, so this actor is its parent
     *   getSender().tell(ref, self()) sends the child's ActorRef back to whoever asked
     */
    @Override
    public Receive createReceive() {
        return receiveBuilder()
                .match(Props.class, this::onProps)
                .build();
    }

    static Props props() {
        return Props.create(SuperVisorActor.class);
    }

    void onProps(Props props) {
        ActorRef child = getContext().actorOf(props);   // create the son here, so I'm the father
        getSender().tell(child, getSelf());             // send back its ref to whom requested it
    }
}
