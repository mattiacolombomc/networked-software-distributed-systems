package com.es1.v2;

/**
 * Variant 2 of exercise 1: ONE message class for both operations.
 * The actor decides what to do by looking at the content (the sign of delta),
 * not at the class of the message.
 */
public class CounterMessage {

    private final int delta;   // +1 = increment, -1 = decrement

    public CounterMessage(int delta) {
        this.delta = delta;
    }

    public int getDelta() {
        return delta;
    }

    // Convenience factories, so the main reads like variant 1.
    public static CounterMessage increment() { return new CounterMessage(+1); }
    public static CounterMessage decrement() { return new CounterMessage(-1); }
}
