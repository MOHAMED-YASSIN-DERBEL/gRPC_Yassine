#!/bin/bash
# Script pour démarrer le serveur

cd "$(dirname "$0")"

echo "======================================"
echo "Démarrage du serveur WordGuess gRPC"
echo "======================================"

mvn exec:java -Dexec.mainClass="server.WordGuessServer"

