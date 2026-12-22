package com.es4;

import lombok.AllArgsConstructor;
import lombok.Value;

@Value //for immutable classes, all attributes will be final
@AllArgsConstructor

public class TextMessage {
    private String message;
}
