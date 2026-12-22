package com.lab.evaluation26;

import akka.actor.AbstractActorWithStash;
import akka.actor.ActorRef;
import akka.actor.Props;

import java.util.HashMap;
import java.util.Map;

public class CounterCoordinatorActor extends AbstractActorWithStash {
	private final Props worker0Props;
	private final Props worker1Props;
	private final ActorRef[] workers = new ActorRef[2];
	private ActorRef requester;
	private final Map<ActorRef, ReportReplyMsg> temporaryReplies;
	
	public CounterCoordinatorActor(Props worker0Props, Props worker1Props) {
		this.worker0Props = worker0Props;
		this.worker1Props = worker1Props;
		temporaryReplies = new HashMap<>();
	}

	public static Props props() {
		return props(CounterWorkerActor.props(0), CounterWorkerActor.props(1));
	}

	public static Props props(Props worker0Props, Props worker1Props) {
		return Props.create(CounterCoordinatorActor.class,
				() -> new CounterCoordinatorActor(worker0Props, worker1Props));
	}

	@Override
	public void preStart() {
		// Create the two workers used by this coordinator
		workers[0] = getContext().actorOf(worker0Props, "worker0");
		workers[1] = getContext().actorOf(worker1Props, "worker1");
	}

	@Override
	public Receive createReceive() {
		return ready();
	}

	public Receive ready() {
		return receiveBuilder()
				.match(RecordMsg.class, this::onRecordMsgWhileReady)
				.match(ReportMsg.class, this::onReportMsgWhileReady)
				.build();
	}


	private void onRecordMsgWhileReady(RecordMsg msg) {
		System.out.println("[Coordinator - READY]: Received " + msg.toString() );
		if(msg.getKey() % 2 == 0){
			workers[0].tell(msg, self());
		}
		else {
			workers[1].tell(msg, self());
		}
	}

	private void onReportMsgWhileReady(ReportMsg msg) {
		System.out.println("[Coordinator - READY]: Received " + msg.toString() );
		requester = sender();
		workers[0].tell(msg, self());
		workers[1].tell(msg, self());
		getContext().become(collecting());
	}

	public Receive collecting() {
		return receiveBuilder()
				.match(RecordMsg.class, this::onRecordMsgWhileCollecting)
				.match(ReportMsg.class, this::onReportMsgWhileCollecting)
				.match(ReportReplyMsg.class, this::onReportReplyMsg)
				.build();
	}

	private void onReportReplyMsg(ReportReplyMsg msg) {
		// We need to wait for both workers replies to arrive
		temporaryReplies.put(sender(), msg);
		if((long) temporaryReplies.size() == 2 ){
			System.out.println("[Coordinator - PROCESSING]: Received the second " + msg.toString());
			// workers have different actorRef so they will not collide in the same entry of the map, so we'll have two entries
			int count = 0;
			int sum = 0;
			for(Map.Entry<ActorRef, ReportReplyMsg> entry : temporaryReplies.entrySet()){
				count += entry.getValue().getCount();
				sum += entry.getValue().getSum();
			}
			ReportReplyMsg reply = new ReportReplyMsg(msg.isReset(), count, sum);
			requester.tell(reply, self());
			getContext().become(ready());
			unstashAll();
			temporaryReplies.clear();
		}else {
			System.out.println("[Coordinator - PROCESSING]: Received the first " + msg.toString());
		}

	}


	private void onReportMsgWhileCollecting(ReportMsg reportMsg) {
		stash();
	}

	private void onRecordMsgWhileCollecting(RecordMsg recordMsg) {
		stash();
	}
}
