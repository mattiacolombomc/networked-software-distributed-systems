# Node-RED

Node-RED is a flow-based programming tool for event-driven applications. A program is a graph of nodes: each node receives a message, does one thing (call an API, run a JavaScript function, write a file, publish on MQTT) and passes the message on along its wires. This folder holds the flows built in two lab sessions, a practice run on a past evaluation, and the flows delivered at the evaluation lab. Every `.json` file is a flow export that can be imported in the Node-RED editor.

| Folder | Content |
|---|---|
| [`lab1/`](lab1/) | seven flows: weather data, state in files and in context, MQTT input, HTTP requests |
| [`lab2/`](lab2/) | two flows: Telegram bots |
| [`eval-2023/`](eval-2023/) | practice solution of a past evaluation: a forecast bot |
| [`evaluation/`](evaluation/) | the flows delivered at the evaluation lab |

## Concepts covered

- Function nodes with several outputs, used to route a message: `lab1/ex0` (2 outputs), `lab1/ex1` (3), `lab2/ex5-1` (3), `lab2/ex5-2` (4), `Parser` in `eval-2023`
- Dropping a message by returning nothing from a function: `lab1/ex2`, `lab1/ex5`, `lab1/ex6`, `Core` in `evaluation`
- Node context (state private to one function node): `lab1/ex1`, `lab1/ex3`, `lab1/ex4` (initial values set in the On Start code), `eval-2023`, `evaluation`
- Flow context (state shared by the nodes of one tab): query counters in `eval-2023`
- Global context (state shared by all tabs): the mean in `lab1/ex3`, the limit in `evaluation`
- Persistence with files: overwrite and read back (`lab1/ex2`), append one line per reading and read line by line (`lab1/ex5`), append-only logs (`lab1/ex6`, `lab2/ex5-2`, `eval-2023`)
- Timers with inject: once at start, every 5 seconds, every 1, 2 or 4 minutes (`lab1/ex1`, `ex2`, `ex3`, `ex5`, `eval-2023`); manual injects with a fixed payload and topic (`evaluation`)
- MQTT in: subscription with QoS 2 to a public sensor topic (`lab1/ex4`). MQTT out: alerts published with QoS 2 (`evaluation`)
- HTTP requests with the response parsed as a JSON object: `lab1/ex5`, `lab1/ex6`
- OpenWeather node: current weather (`lab1/ex0` to `ex3`, `lab2`), five-day forecast (`eval-2023`)
- Telegram receiver, sender and message template with `{{payload.x}}` placeholders: `lab2`, `eval-2023`
- Carrying data on an extra message property when the next node replaces `msg.payload`: `msg.current` in `lab1/ex2`, `msg.query` in `eval-2023`

## Flows

| Path | What it does | Key nodes |
|---|---|---|
| `lab1/ex0-high-low.json` | On click, reads the current weather in Milan and sends "high" or "low" to one of two outputs, with a 20 °C threshold. | inject, openweathermap, function (2 outputs), debug |
| `lab1/ex1-higher-lower-equal.json` | Every minute compares temperature and humidity with the previous reading and sends the result to one of three outputs: higher, lower, equal. | inject (repeat), openweathermap, two functions (3 outputs each) |
| `lab1/ex2-mean-with-files.json` | Three flows that share state through two text files. Every minute: mean of the current and the previous temperature, both saved. Every two minutes: print the mean. Every five seconds: emit an alert if the mean is above 10. An inject at start empties the two files. | inject, openweathermap, file in, file, function |
| `lab1/ex3-mean-with-context.json` | The same three flows without files: previous temperature in node context, mean in global context. | inject, openweathermap, function |
| `lab1/ex4-mqtt-max-values.json` | Subscribes to an MQTT topic that carries air sensor readings and keeps the maximum seen so far of temperature, humidity, PM2.5 and PM10. | mqtt in, function, debug |
| `lab1/ex5-pollen-log.json` | Every two minutes an HTTP GET fetches the current pollen values for Milan and appends them to a log file. Every four minutes the log is read line by line, each line is parsed and printed. | inject, http request, function, file, file in, json |
| `lab1/ex6-uv-index.json` | On click fetches the UV index. One output carries the current value, logged to a file if above 3. The other carries the forecast, from which the mean of the remaining values of the same day is computed. | inject, http request, function (2 outputs), file |
| `lab2/ex5-1-temperature.json` | Telegram bot that answers a question about its name, the current temperature in Milan or in Rome, and replies with a default text to anything else. | chatbot-telegram-receive, function (3 outputs), openweathermap, chatbot-message, chatbot-telegram-send |
| `lab2/ex5-2-greeting-userlog.json` | The same bot plus a greeting: on "My name is X" it replies with a hello and appends the name to `userlog.txt`. | as above, function (4 outputs), file |
| `eval-2023/eval23-forecast-bot.json` | Telegram bot that answers with the weather forecast or the wind speed for tomorrow or in two days, in Milan or Rome. It tells whether the answer changed since the last time the same question was asked, and every minute logs to `querylog.txt` how many forecast and wind queries it served. | chatbot-telegram-receive, function (3 outputs), openweathermap (forecast), chatbot-message, chatbot-telegram-send, inject, file |

Notes on `eval-2023`: `Parser` matches keywords in the text, routes by city and stores the request in `msg.query`. The second function picks the forecast entry (one every three hours, so eight entries per day), keeps the last answer per question in node context and increments a counter in flow context. A third function, driven by an inject, writes the counters to the log and resets them.

## Evaluation lab

Done in a group of three in a timed lab session. The starting point was a template with two tabs that contained only inject nodes: sample readings, reset and report buttons, and two buttons that set a limit. The processing nodes were added on top of it.

**The problem.** CO2 readings arrive from two rooms, A and B. Each reading is a message with the room in `msg.topic` and the value in `msg.payload`. A limit is set from a separate tab and can change while the system runs. When a room produces two readings in a row above the limit, one alert is raised with the room, the reading and the limit. Further readings above the limit in the same run raise no new alert, and a reading at or below the limit ends the run. On request, a report gives the last reading of each room, the current limit and the number of alerts raised so far. A full reset clears everything. A reset of one room clears its last reading and its run, and leaves the other room and the alert total as they are.

**Configuration tab.** The two inject nodes (limit 1000 and limit 1200) feed one function with no outputs, which stores the value in global context under `threshold`. No limit is written in the Monitoring tab.

**Monitoring tab.**

- Four small functions label the template injects before they reach the main function: full reset and report set `msg.topic`, the two room resets set `msg.payload`. The sample injects go to the main function directly.
- `Core` is one function node that holds all the logic and all the state in its node context: last reading per room, count of consecutive readings above the limit per room, total alerts. It dispatches on `msg.topic`. On a sample it stores the reading, reads the limit from global context, updates the count and returns an alert object only on the second consecutive reading above the limit. Resets update the state and return no message. A report returns an object with the two readings, the limit and the alert total.
- The single output of `Core` is wired to two nodes. An `mqtt out` node publishes the message with QoS 2 on a topic of the course broker. A `format` function turns the object into one line of text (`ALERT room=... co2=... limit=...` or `REPORT A=... B=... limit=... alerts=...`) for a debug node.

## How to run

Developed with Node.js 26 and Node-RED 5.0.9. Palette extensions: `node-red-node-openweathermap` (lab 1, lab 2, `eval-2023`; version 1.0.1 in the exports) and `node-red-contrib-chatbot` (lab 2, `eval-2023`; version 2.0.8 in the exports).

**Flows.**

1. Install the two extensions from Menu > Manage palette > Install.
2. In the Node-RED editor open Menu > Import, select a `.json` file and import it. Each file creates its own tab (`evaluation/flows.json` creates two).
3. Set the credentials. Node-RED does not export them, so the files contain no API key and no bot token:
   - OpenWeather API key in every `openweathermap` node;
   - Telegram bot token in the bot configuration node used by the Telegram receiver and sender nodes. The `eval-2023` export does not include that configuration node: import a `lab2` flow first, or select a bot in its receiver and sender nodes.
4. Press Deploy.

MQTT: `lab1/ex4` and `evaluation` use the course public broker stored in their `mqtt-broker` configuration node. To use a local Mosquitto broker instead, change server and port in that node.

Evaluation flows: after Deploy, click SET LIMIT 1000 in the Configuration tab, then RESET ALL in the Monitoring tab, then the sample, reset and report injects. Output appears in the Debug sidebar.

File nodes use relative file names, so the log and state files are created in the working directory of the Node-RED process.
