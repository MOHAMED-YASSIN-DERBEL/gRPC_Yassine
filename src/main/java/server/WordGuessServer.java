package server;

import io.grpc.Server;
import io.grpc.ServerBuilder;

import java.io.IOException;

/**
 * Serveur gRPC pour le jeu de devinettes de mots
 */
public class WordGuessServer {
    private Server server;
    private static final int PORT = 50051;

    /**
     * Démarrer le serveur
     */
    public void start() throws IOException {
        server = ServerBuilder.forPort(PORT)
                .addService(new WordGuessServiceImpl())
                .build()
                .start();

        System.out.println("===============================================");
        System.out.println("Serveur WordGuess démarré sur le port " + PORT);
        System.out.println("En attente de connexions de joueurs...");
        System.out.println("===============================================\n");

        // Ajouter un hook pour arrêter proprement le serveur
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.err.println("\n*** Arrêt du serveur suite à l'interruption du JVM ***");
            try {
                WordGuessServer.this.stop();
            } catch (InterruptedException e) {
                e.printStackTrace(System.err);
            }
            System.err.println("*** Serveur arrêté ***");
        }));
    }

    /**
     * Arrêter le serveur
     */
    public void stop() throws InterruptedException {
        if (server != null) {
            server.shutdown().awaitTermination();
        }
    }

    /**
     * Attendre l'arrêt du serveur
     */
    public void blockUntilShutdown() throws InterruptedException {
        if (server != null) {
            server.awaitTermination();
        }
    }

    /**
     * Point d'entrée principal
     */
    public static void main(String[] args) throws IOException, InterruptedException {
        final WordGuessServer server = new WordGuessServer();
        server.start();
        server.blockUntilShutdown();
    }
}

