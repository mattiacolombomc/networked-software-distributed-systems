package com.es3;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;

@Data
@AllArgsConstructor
@Builder
public class PutMsg extends AbstractMessage{

    private final String name;
    private final String email;
}
