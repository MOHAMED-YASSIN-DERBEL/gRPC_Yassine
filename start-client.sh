#!/bin/bash
# Script pour démarrer un client

cd "$(dirname "$0")"

echo "======================================"
echo "Démarrage du client WordGuess"
echo "======================================"

mvn exec:java -Dexec.mainClass="client.WordGuessClient"

