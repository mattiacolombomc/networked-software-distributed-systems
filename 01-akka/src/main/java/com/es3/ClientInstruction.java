package com.es3;

import lombok.AllArgsConstructor;
import lombok.Data;

/**
 * One instruction the main hands to the client: "put this contact" or "get this name".
 * This is NOT a message exchanged with the server: it only tells the client what to do.
 */
@Data
@AllArgsConstructor
public class ClientInstruction {

    // Instruction types. For GET the email field is unused (pass null).
    public static final int PUT = 0;
    public static final int GET = 1;

    private final int instructionType;
    private final String name;
    private final String email;
}
