# Evaluation lab - Contiki-NG

## Group number: 25

## Solution description

Every message is an array of two integers. A request carries the operation, push or pull, and the value to push. A reply carries the result and the value pushed or pulled. On hold means the request is suspended, resume means it completed. 
The server is the RPL root. The buffer is one integer and a flag that says if it is full. The UDP callback handles the requests that can complete at once. Otherwise it saves the client address, and the value for a push, and answers on hold. There is one producer and one consumer, so one push and one pull on hold are enough.
Two more processes complete the operations on hold, one for push and one for pull. Each one sleeps until the buffer permits its operation. The callback wakes them up with process_poll, so the server never busy waits and uses no timer. Then the process sends resume to the saved client.
Producer and consumer schedule the next request with a random timer. After sending, the process waits for the complete or the resume message, so a suspended client sends nothing more.
