package com.lab.evaluation26;

import akka.actor.AbstractActor;
import akka.actor.Props;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

public class CounterWorkerActor extends AbstractActor {
	private final int workerId;
	private int count;
	private int sum;
	private final Map<Integer, Integer> countMap;

	public CounterWorkerActor(int workerId) {
		this.workerId = workerId;
		count = 0;
		sum = 0;
		countMap = new HashMap<>();
	}

	public static Props props(int workerId) {
		return Props.create(CounterWorkerActor.class, () -> new CounterWorkerActor(workerId));
	}

	@Override
	public Receive createReceive() {
		return receiveBuilder()
				.match(RecordMsg.class, this::onRecordMsg)
				.match(ReportMsg.class, this::onReportMsg)
				.match(ProcessingMsg.class, this::onProcessingMsg)
				.build();
	}

	private void onProcessingMsg(ProcessingMsg msg) {
		System.out.println("[Worker]: Received " + msg.toString() );
		// Since the coordinator will stash all other messages coming from the client while the system is processing a report
		// we can assume that workers will not receive any message between receiving a ReportMsg and answering with a ReportReplyMsg (sim. processing phase)
		ReportReplyMsg reply = new ReportReplyMsg(msg.isReset(), count, sum);
		msg.getCounterCoordinator().tell(reply, self());
		if(msg.isReset()){
			countMap.clear();
			count = 0;
			sum = 0;
		}
	}

	private void onReportMsg(ReportMsg msg) {
		System.out.println("[Worker]: Received " + msg.toString() );
		ProcessingMsg processingMsg = new ProcessingMsg(msg.isReset(), sender());
		getContext().system().scheduler().scheduleOnce(
				Duration.ofSeconds(3),
				self(),
				processingMsg,
				getContext().dispatcher(),
				self()
		);
	}

	private void onRecordMsg(RecordMsg msg) {
		System.out.println("[Worker]: Received " + msg.toString() );
		countMap.put(msg.getKey(), msg.getValue());
		// each time we receive a message, we increase the counter
		count++;
		sum=0;

		//and then we freshly re-compute the sum from the updated values of the hashmap
		for(Map.Entry<Integer,Integer> entry : countMap.entrySet()) {
			sum += entry.getValue();
		}

	}

}
