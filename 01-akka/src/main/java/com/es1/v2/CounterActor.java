package com.es1.v2;

import akka.actor.AbstractActor;
import akka.actor.Props;

/**
 * Variant 2 of exercise 1: message SELECTORS.
 *
 * receiveBuilder().match(Class, predicate, handler) takes a second argument: a predicate
 * on the message content. Akka tries the clauses in order and runs the first one whose
 * class matches AND whose predicate is true. Same class, different clauses.
 */
public class CounterActor extends AbstractActor {

    private int counter;

    public CounterActor() {
        this.counter = 0;
    }

    @Override
    public Receive createReceive() {
        return receiveBuilder()
                // selector on content: positive delta -> increment
                .match(CounterMessage.class, m -> m.getDelta() > 0, this::onIncrement)
                // selector on content: negative delta -> decrement
                .match(CounterMessage.class, m -> m.getDelta() < 0, this::onDecrement)
                // delta == 0 falls through here (no predicate): ignored, but not "unhandled"
                .match(CounterMessage.class, m -> System.out.println("Zero delta, nothing to do"))
                .build();
    }

    void onIncrement(CounterMessage msg) {
        counter += msg.getDelta();
        System.out.println("Counter increased to " + counter);
    }

    void onDecrement(CounterMessage msg) {
        counter += msg.getDelta();
        System.out.println("Counter decreased to " + counter);
    }

    static Props props() {
        return Props.create(CounterActor.class);
    }

}
