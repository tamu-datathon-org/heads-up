# heads-up
End-to-end structure and architecture for TD 2026's Poker Bot Tournament

![Heads Up's Underlying Structure](https://i.imgur.com/9UDfu8o.png)

## Participant Bundle
Includes all files a participant will receive to build out a submission

## Build Pipeline
Converting participant submissions to a compatible medium for the Evaluation Infrastructure.

## Database
Store participant agents, each agent's record (Win/Loss/Chop), and match history in a PostgreSQL instance.

## Evaluation Architecture
Simulating a tournament between participant submissions as Kubernetes Job matches
