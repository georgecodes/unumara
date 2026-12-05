# A simple HTTP chatroom

This shall be a simple chatroom written in Golang.

Access shall be via HTTP following a simple protocol:

 * Client requests access at POST /api/chat/hello, providing a username
 * Server asserts whether username is unique, and then accepts or denies request
 * Client can then POST /api/chat including their username, and the text of their message in the body
 * Server then returns any new messages in the chatroom in response

All of this shall be persisted in sqlite

All interactions logged also to stdout

Also provide a VueJS web client