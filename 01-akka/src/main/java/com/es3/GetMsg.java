package com.es3;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;

@Data
@AllArgsConstructor
@Builder
public class GetMsg extends AbstractMessage{
    private final String name;

}
