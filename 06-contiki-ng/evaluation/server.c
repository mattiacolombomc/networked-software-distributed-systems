// Group 25

#include "contiki.h"
#include "net/routing/routing.h"
#include "net/netstack.h"
#include "net/ipv6/simple-udp.h"

#include "sys/log.h"
#define LOG_MODULE "App"
#define LOG_LEVEL LOG_LEVEL_INFO

#define UDP_CLIENT_PORT	8765
#define UDP_SERVER_PORT	5678

#define OP_PUSH   1
#define OP_PULL  2

#define REPLY_PUSH_COMPLETE  1
#define REPLY_PUSH_ON_HOLD 2
#define REPLY_PUSH_RESUME 3
#define REPLY_PULL_COMPLETE 4
#define REPLY_PULL_ON_HOLD 5
#define REPLY_PULL_RESUME 6

static struct simple_udp_connection udp_conn;

static int value = 0;
static int buffer_full = 0;

static int push_on_hold = 0;
static int on_hold_value;
static uip_ipaddr_t push_client;

static int pull_on_hold = 0;
static uip_ipaddr_t pull_client;

PROCESS(udp_server_process, "UDP server");
PROCESS(push_process, "Push on hold process");
PROCESS(pull_process, "Pull on hold process");
AUTOSTART_PROCESSES(&udp_server_process, &push_process, &pull_process);
/*---------------------------------------------------------------------------*/

static void
udp_rx_callback(struct simple_udp_connection* c,
                const uip_ipaddr_t* sender_addr,
                uint16_t sender_port,
                const uip_ipaddr_t* receiver_addr,
                uint16_t receiver_port,
                const uint8_t* data,
                uint16_t datalen)
{
    const int* msg = (const int*)data;
    int operation = msg[0];
    int new_value = msg[1];
    int reply[2];

    if (operation == OP_PUSH)
    {
        LOG_INFO("PUSH %d request from ", new_value);
        LOG_INFO_6ADDR(sender_addr);
        LOG_INFO_("\n");

        if (push_on_hold && uip_ipaddr_cmp(&push_client, sender_addr))
        {
            LOG_INFO("This client already has a PUSH on hold: request ignored\n");
            return;
        }

        if (!buffer_full)
        {
            //Positive outcome: hadn't been pushed in the past, so we can fill it
            value = new_value;
            buffer_full = 1;
            LOG_INFO("PUSH %d completed: buffer contains %d\n", new_value, value);
            reply[0] = REPLY_PUSH_COMPLETE;
            reply[1] = value;
            simple_udp_sendto(&udp_conn, reply, sizeof(reply), sender_addr);

            //The buffer is full now: a PULL on hold can complete
            process_poll(&pull_process);
        }
        else
        {
            //WAS pushed in the past: we need to put the operation on hold
            //(and wait for a pull to unlock)
            push_on_hold = 1;
            on_hold_value = new_value;
            uip_ipaddr_copy(&push_client, sender_addr);
            LOG_INFO("Buffer full (%d): PUSH %d ON HOLD\n", value, new_value);
            reply[0] = REPLY_PUSH_ON_HOLD;
            reply[1] = new_value;
            simple_udp_sendto(&udp_conn, reply, sizeof(reply), sender_addr);
            //NOTE: only a PULL can unlock starting from this state
        }
    }
    else if (operation == OP_PULL)
    {
        LOG_INFO("PULL request from ");
        LOG_INFO_6ADDR(sender_addr);
        LOG_INFO_("\n");

        if (pull_on_hold && uip_ipaddr_cmp(&pull_client, sender_addr))
        {
            LOG_INFO("This client already has a PULL on hold: request ignored\n");
            return;
        }

        if (buffer_full)
        {
            //Positive case: pull can be completed
            reply[0] = REPLY_PULL_COMPLETE;
            reply[1] = value;
            buffer_full = 0;
            LOG_INFO("PULL completed, returned %d: buffer empty\n", reply[1]);
            simple_udp_sendto(&udp_conn, reply, sizeof(reply), sender_addr);

            //The buffer is empty now: a PUSH on hold can complete
            process_poll(&push_process);
        }
        else
        {
            //Negative case: pull cannot be completed, we need to put it on hold
            pull_on_hold = 1;
            uip_ipaddr_copy(&pull_client, sender_addr);
            LOG_INFO("Buffer empty: PULL ON HOLD\n");
            reply[0] = REPLY_PULL_ON_HOLD;
            reply[1] = 0;
            simple_udp_sendto(&udp_conn, reply, sizeof(reply), sender_addr);
        }
    }
    else
    {
        //Default case: unexpected operation
        LOG_ERR("Unexpected operation: %d\n", operation);
    }
}
/*---------------------------------------------------------------------------*/
//A push on hold sleeps here until the buffer is empty.
PROCESS_THREAD(push_process, ev, data)
{
    static int reply[2];

    PROCESS_BEGIN();

    while (1)
    {
        PROCESS_WAIT_EVENT_UNTIL(push_on_hold == 1 && buffer_full == 0);

        value = on_hold_value;
        buffer_full = 1;
        push_on_hold = 0;
        LOG_INFO("PUSH %d RESUMED and completed: buffer contains %d\n", on_hold_value, value);
        reply[0] = REPLY_PUSH_RESUME;
        reply[1] = value;
        simple_udp_sendto(&udp_conn, reply, sizeof(reply), &push_client);
    }

    PROCESS_END();
}

/*---------------------------------------------------------------------------*/
// A pull on hold sleeps here until the buffer is full: woken up after a push
PROCESS_THREAD(pull_process, ev, data)
{
    static int reply[2];

    PROCESS_BEGIN();

    while (1)
    {
        PROCESS_WAIT_EVENT_UNTIL(pull_on_hold == 1 && buffer_full == 1);

        reply[0] = REPLY_PULL_RESUME;
        reply[1] = value;
        buffer_full = 0;
        pull_on_hold = 0;
        LOG_INFO("PULL RESUMED and completed, returned %d: buffer empty\n", reply[1]);
        simple_udp_sendto(&udp_conn, reply, sizeof(reply), &pull_client);
    }

    PROCESS_END();
}

/*---------------------------------------------------------------------------*/
PROCESS_THREAD(udp_server_process, ev, data)
{
    PROCESS_BEGIN();

    // Initialize DAG root
    NETSTACK_ROUTING.root_start();

    // Initialize UDP connection
    simple_udp_register(&udp_conn, UDP_SERVER_PORT, NULL,
                        UDP_CLIENT_PORT, udp_rx_callback);

    PROCESS_END();
}

/*---------------------------------------------------------------------------*/
