package com.es2;

import akka.actor.AbstractActorWithStash;
import akka.actor.Props;

public class CounterActor extends AbstractActorWithStash {

	private int counter;

	public CounterActor() {
		this.counter = 0;
	}

	@Override
	public Receive createReceive() {
		return receiveBuilder()
				.match(CounterIncrement.class, this::onCounterIncrement)
				.match(CounterDecrement.class, this::onCounterDecrement)
				.build();
	}


	void onCounterIncrement(CounterIncrement msg){
		++counter;
		System.out.println("Counter increased to " + counter);
		unstash(); //note: if we have some messages that get unstashed and meanwhile other messages come from the network, we cannot make any prediction about the order in which messages get processed; neither the stash order is preserved (it is platform-dependent)
	}

	void onCounterDecrement(CounterDecrement msg){
		if(counter <= 0){
			this.stash();
			return;
		}
		--counter;
		System.out.println("Counter decreased to " + counter);
	}


	static Props props() {
		return Props.create(CounterActor.class);
	}

}
