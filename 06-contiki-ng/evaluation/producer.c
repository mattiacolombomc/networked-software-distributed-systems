// Group 25

#include "contiki.h"
#include "net/routing/routing.h"
#include "random.h"
#include "net/netstack.h"
#include "net/ipv6/simple-udp.h"

#include "sys/log.h"
#define LOG_MODULE "App"
#define LOG_LEVEL LOG_LEVEL_INFO

#define UDP_CLIENT_PORT	8765
#define UDP_SERVER_PORT	5678

// Protocol: same as in the server. Every message is int msg[2] = { type, value }
#define OP_PUSH   1
#define OP_PULL  2

#define REPLY_PUSH_COMPLETE  1
#define REPLY_PUSH_ON_HOLD 2
#define REPLY_PUSH_RESUME 3
#define REPLY_PULL_COMPLETE 4
#define REPLY_PULL_ON_HOLD 5
#define REPLY_PULL_RESUME 6

// The next push is scheduled after a random time between 5 and 15 seconds
#define MIN_INTERVAL     (5 * CLOCK_SECOND)
#define RANDOM_INTERVAL  (10 * CLOCK_SECOND)

static struct simple_udp_connection udp_conn;

// 1 from when the push is sent until the server says that it completed
static int operation_pending = 0;

/*---------------------------------------------------------------------------*/
PROCESS(udp_client_process, "UDP producer");
AUTOSTART_PROCESSES(&udp_client_process);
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

    if (msg[0] == REPLY_PUSH_ON_HOLD)
    {
        //The push is still pending: nothing to do, the process keeps waiting
        LOG_INFO("PUSH %d ON HOLD: no new push until it completes\n", msg[1]);
    }
    else if (msg[0] == REPLY_PUSH_COMPLETE || msg[0] == REPLY_PUSH_RESUME)
    {
        LOG_INFO("PUSH %d completed\n", msg[1]);
        operation_pending = 0;
        process_poll(&udp_client_process);
    }
}

/*---------------------------------------------------------------------------*/
PROCESS_THREAD(udp_client_process, ev, data)
{
    static struct etimer periodic_timer;
    static int value = 0;
    int msg[2];
    uip_ipaddr_t dest_ipaddr;

    PROCESS_BEGIN();

    //Initialize UDP connection
    simple_udp_register(&udp_conn, UDP_CLIENT_PORT, NULL,
                        UDP_SERVER_PORT, udp_rx_callback);

    while (1)
    {
        //Random timer: it only schedules the next push
        etimer_set(&periodic_timer, MIN_INTERVAL + (random_rand() % RANDOM_INTERVAL));
        PROCESS_WAIT_EVENT_UNTIL(etimer_expired(&periodic_timer));

        if (NETSTACK_ROUTING.node_is_reachable() && NETSTACK_ROUTING.get_root_ipaddr(&dest_ipaddr))
        {
            //Send to DAG root
            value++;
            msg[0] = OP_PUSH;
            msg[1] = value;
            LOG_INFO("Sending PUSH %d to ", value);
            LOG_INFO_6ADDR(&dest_ipaddr);
            LOG_INFO_("\n");
            operation_pending = 1;
            simple_udp_sendto(&udp_conn, msg, sizeof(msg), &dest_ipaddr);

            //Wait here until the server says that the push completed
            PROCESS_WAIT_EVENT_UNTIL(operation_pending == 0);
        }
        else
        {
            LOG_INFO("Not reachable yet\n");
        }
    }

    PROCESS_END();
}

/*---------------------------------------------------------------------------*/
