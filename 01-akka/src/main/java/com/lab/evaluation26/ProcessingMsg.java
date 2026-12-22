package com.lab.evaluation26;

import akka.actor.ActorRef;

public class ProcessingMsg {
    private final boolean reset;
    private final ActorRef counterCoordinator;

    public ProcessingMsg(boolean reset, ActorRef counterCoordinator) {
        this.reset = reset;
        this.counterCoordinator = counterCoordinator;
    }

    public boolean isReset(){
        return reset;
    }

    public ActorRef getCounterCoordinator(){
        return counterCoordinator;
    }

    @Override
    public String toString() { return "ProcessingMsg(reset=" + reset + ")"; }
}
