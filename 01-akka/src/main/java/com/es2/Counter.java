package com.es2;

import akka.actor.ActorRef;
import akka.actor.ActorSystem;

import java.io.IOException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class Counter {

	private static final int numThreads = 10;
	private static final int numMessages = 100;

	public static void main(String[] args) {

		final ActorSystem sys = ActorSystem.create("System");
		final ActorRef counter = sys.actorOf(CounterActor.props(), "counter");

		// Send messages from multiple threads in parallel
		final ExecutorService exec = Executors.newFixedThreadPool(numThreads);

		// Specific testing required by Exercise 2
		counter.tell(new CounterDecrement(), ActorRef.noSender());
		counter.tell(new CounterDecrement(), ActorRef.noSender());
		counter.tell(new CounterIncrement(), ActorRef.noSender());
		counter.tell(new CounterDecrement(), ActorRef.noSender());
		counter.tell(new CounterIncrement(), ActorRef.noSender());
		counter.tell(new CounterIncrement(), ActorRef.noSender());
		
		// Wait for all messages to be sent and received
		try {
			System.in.read();
		} catch (IOException e) {
			e.printStackTrace();
		}
		exec.shutdown();
		sys.terminate();

	}

}
