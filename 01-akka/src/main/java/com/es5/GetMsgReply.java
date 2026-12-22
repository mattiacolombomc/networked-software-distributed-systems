package com.es5;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;

@Data
@AllArgsConstructor
@Builder
public class GetMsgReply {
    private final String name;
    private final String email;
    private final boolean found;
}
