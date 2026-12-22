package com.es4;

import akka.actor.AbstractActorWithStash;
import akka.actor.Props;

public class ServerActor extends AbstractActorWithStash {

    @Override
    public Receive createReceive() {
        return awake(); //initial behaviour
    }

    public ServerActor() {
    }

    // Two match clauses, one per message type the server accepts (exercise text).
    public Receive awake() {
        return receiveBuilder()
                .match(TextMessage.class, this::onTextMessageAwake)
                .match(SleepMessage.class, this::onSleepMessage)
                .build();
    }



    public Receive sleep() {
        return receiveBuilder()
                .match(TextMessage.class, this::onTextMessageSleep)
                .match(WakeupMessage.class, this::onWakeupMessage)
                .build();
    }

    void onTextMessageAwake(TextMessage msg) {
        System.out.println("[Server - awake]: received text: " + msg.getMessage());
        // We need to reply to each received TextMessage
        sender().tell(msg, self());

    }

    void onTextMessageSleep(TextMessage msg) {
        System.out.println("[Server - sleeping]: received text: " + msg.getMessage());
        stash();
    }

    void onWakeupMessage(WakeupMessage msg) {
        System.out.println("[Server]: received wakeup message");
        getContext().become(awake());
        // Release ALL the texts accumulated while sleeping, in the order they were received
        // (slide 2 p.9: unstashAll() "extracts all the messages from the stash, in the same order
        // in which they were added"). They are prepended to the mailbox, so they are echoed BEFORE
        // any text that arrived after the wakeup: "accumulated first, then new" (literal reading
        // of the exercise text).
        //
        //  Why NOT a single unstash() here. Walkthrough with main sending: Sleep, A, B, Wakeup
        //    mailbox [Sleep][A][B][Wakeup]  stash []
        //    Sleep   -> become(sleep)
        //    A       -> stash()             mailbox [B][Wakeup]   stash [A]
        //    B       -> stash()             mailbox [Wakeup]      stash [A, B]
        //    Wakeup  -> become(awake); unstash() moves ONLY the oldest to the head of the mailbox
        //                                   mailbox [A]           stash [B]
        //    A       -> echoed (awake state does no unstash)
        //                                   mailbox []            stash [B]   <- B is lost forever
        //
        //  ORDER FACTS (slide 2 + Akka docs): the stash is FIFO. unstashAll() puts ALL stashed
        //  messages at the head of the mailbox "in the same order in which they were added", so
        //  they are processed before any newer message already queued. The single unstash() chain
        //  (one unstash per echo, prof's ex4) also keeps the order among stashed messages, but
        //  interleaves them with new ones. Both are acceptable; the order of the
        //  stashed messages is preserved in both. What is NOT deterministic is the arrival order
        //  between different senders (slide 1), and no unstash can fix that.
        unstashAll();
    }


    void onSleepMessage(SleepMessage msg) {
        System.out.println("[Server]: received sleep message");
        getContext().become(sleep());

    }
    // Same pattern as the client: the Props recipe returned by a static method.
    static Props props() {
        return Props.create(ServerActor.class);
    }

}
