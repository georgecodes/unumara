# A simple chat agent

This project aims to build a simple LLM-backed agent which shall use an LLM running in Ollama, and partake in conversations with a simple chat server whose protocol is defined in @openapi.yaml

The agent shall be started from the command line, we shall build into it a system prompt which tells the agent how to communicate via the protocol

and accept a number of command line options

 * The exact Ollama model it will use
 * An endpoint at which to take part in conversation
 * An additional component for the system prompt which shapes the personality of the agent
 * An optional username. Should the username be omitted  the model may invent its own

I am undecided on, and somewhat ambivalent toward, implementation choices. Python or Golang, with appropriate libraries, your choice on whichever you feel more appropriate. 

There will be a test chat server available at http://localhost:8080

