package com.es4;

import akka.actor.ActorRef;
import lombok.Value;

/**
 * Main -> client: "this is the server you must talk to". Same role as the ConfigMsg of the course examples:
 * the ActorRef travels inside a message (slide 1: "ActorRefs can be passed as part of messages").
 */
@Value
public class ConfigMessage {
    ActorRef server;
}
