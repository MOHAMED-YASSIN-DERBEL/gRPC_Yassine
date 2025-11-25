package client;

import com.wordguess.grpc.*;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;

import java.util.List;
import java.util.Scanner;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Client gRPC pour le jeu de devinettes de mots
 */
public class WordGuessClient {
    private final ManagedChannel channel;
    private final WordGuessServiceGrpc.WordGuessServiceBlockingStub blockingStub;
    private final WordGuessServiceGrpc.WordGuessServiceStub asyncStub;

    private String sessionId;
    private String pseudo;
    private int currentRound;
    private final CountDownLatch finishLatch = new CountDownLatch(1);
    private boolean waitingForInput = false;

    /**
     * Constructeur
     */
    public WordGuessClient(String host, int port) {
        this.channel = ManagedChannelBuilder.forAddress(host, port)
                .usePlaintext()
                .build();

        this.blockingStub = WordGuessServiceGrpc.newBlockingStub(channel);
        this.asyncStub = WordGuessServiceGrpc.newStub(channel);
    }

    /**
     * Fermer la connexion
     */
    public void shutdown() throws InterruptedException {
        channel.shutdown().awaitTermination(5, TimeUnit.SECONDS);
    }

    /**
     * Démarrer le jeu
     */
    public void play() {
        Scanner scanner = new Scanner(System.in);

        try {
            // Demander le pseudo
            System.out.println("╔════════════════════════════════════════════════╗");
            System.out.println("║    JEU DE DEVINETTES DE MOTS - gRPC Client     ║");
            System.out.println("╚════════════════════════════════════════════════╝");
            System.out.print("\nEntrez votre pseudo: ");
            pseudo = scanner.nextLine().trim();

            // Enregistrer le joueur
            RegisterRequest registerRequest = RegisterRequest.newBuilder()
                    .setPseudo(pseudo)
                    .build();

            RegisterResponse registerResponse = blockingStub.registerPlayer(registerRequest);

            if (!registerResponse.getSuccess()) {
                System.err.println("Erreur d'enregistrement: " + registerResponse.getMessage());
                return;
            }

            sessionId = registerResponse.getSessionId();
            System.out.println("\n✓ " + registerResponse.getMessage());

            // Afficher la matrice initiale
            displayMatrix();

            System.out.println("\nEn attente du début du jeu...\n");

            // Démarrer le stream des mises à jour
            startGameStream();

            // Attendre la fin du jeu
            finishLatch.await();

        } catch (Exception e) {
            System.err.println("Erreur: " + e.getMessage());
            e.printStackTrace();
        }
    }

    /**
     * Démarrer le stream des mises à jour du jeu
     */
    private void startGameStream() {
        StreamRequest streamRequest = StreamRequest.newBuilder()
                .setSessionId(sessionId)
                .build();

        asyncStub.streamGameUpdates(streamRequest, new StreamObserver<GameUpdate>() {
            @Override
            public void onNext(GameUpdate update) {
                handleGameUpdate(update);
            }

            @Override
            public void onError(Throwable t) {
                System.err.println("Erreur de stream: " + t.getMessage());
                finishLatch.countDown();
            }

            @Override
            public void onCompleted() {
                System.out.println("\n=== Connexion terminée ===");
                finishLatch.countDown();
            }
        });
    }

    /**
     * Gérer les mises à jour du jeu
     */
    private void handleGameUpdate(GameUpdate update) {
        switch (update.getType()) {
            case NEW_ROUND:
                handleNewRound(update);
                break;
            case ROUND_RESULT:
                handleRoundResult(update);
                break;
            case GAME_END:
                handleGameEnd(update);
                break;
        }
    }

    /**
     * Gérer le début d'une nouvelle manche
     */
    private void handleNewRound(GameUpdate update) {
        currentRound = update.getRoundNumber();

        System.out.println("\n╔════════════════════════════════════════════════╗");
        System.out.println("║             MANCHE " + currentRound + " / 10                      ║");
        System.out.println("╚════════════════════════════════════════════════╝");
        System.out.println("\n📝 Indice: " + update.getHint());
        System.out.println("\n⏱  Vous avez 60 secondes pour deviner!");

        // Afficher la matrice
        printMatrix(update.getMatrixRowsList());

        // Demander la proposition dans un thread séparé
        waitingForInput = true;
        Thread inputThread = new Thread(() -> {
            Scanner scanner = new Scanner(System.in);
            System.out.print("\n➤ Votre proposition: ");
            String guess = scanner.nextLine().trim();

            if (waitingForInput && !guess.isEmpty()) {
                submitGuess(guess);
            }
        });
        inputThread.setDaemon(true);
        inputThread.start();
    }

    /**
     * Soumettre une proposition
     */
    private void submitGuess(String guess) {
        waitingForInput = false;

        try {
            GuessRequest request = GuessRequest.newBuilder()
                    .setSessionId(sessionId)
                    .setRoundNumber(currentRound)
                    .setGuessedWord(guess)
                    .build();

            GuessResponse response = blockingStub.submitGuess(request);

            System.out.println();
            if (response.getCorrect()) {
                System.out.println("✓✓✓ BRAVO! Mot correct! +10 points ✓✓✓");
            } else {
                System.out.println("✗ " + response.getMessage());
            }
            System.out.println("📊 Votre score actuel: " + response.getCurrentScore() + " points");

        } catch (Exception e) {
            System.err.println("Erreur lors de l'envoi: " + e.getMessage());
        }
    }

    /**
     * Gérer le résultat d'une manche
     */
    private void handleRoundResult(GameUpdate update) {
        waitingForInput = false;

        System.out.println("\n" + "═".repeat(50));
        System.out.println("RÉSULTAT DE LA MANCHE " + update.getRoundNumber());
        System.out.println("═".repeat(50));

        System.out.println("\n🔑 Le mot était: " + update.getRevealedWord());

        if (update.getWordFound()) {
            System.out.println("✓ Trouvé par: " + String.join(", ", update.getWinnersList()));
        } else {
            System.out.println("✗ Personne n'a trouvé le mot");
        }

        // Afficher la matrice mise à jour
        System.out.println("\nMatrice mise à jour:");
        printMatrix(update.getMatrixRowsList());

        // Afficher les scores
        displayScores(update.getFinalScoresList());

        if (update.getRoundNumber() < 10) {
            System.out.println("\n⏳ Prochaine manche dans 5 secondes...");
        }
    }

    /**
     * Gérer la fin du jeu
     */
    private void handleGameEnd(GameUpdate update) {
        waitingForInput = false;

        System.out.println("\n╔════════════════════════════════════════════════╗");
        System.out.println("║              FIN DU JEU                        ║");
        System.out.println("╚════════════════════════════════════════════════╝");

        // Afficher la matrice finale
        System.out.println("\nMatrice finale:");
        printMatrix(update.getMatrixRowsList());

        // Afficher le classement final
        System.out.println("\n🏆 CLASSEMENT FINAL 🏆");
        System.out.println("═".repeat(50));

        List<PlayerScore> scores = update.getFinalScoresList();
        for (PlayerScore score : scores) {
            String medal = "";
            switch (score.getRank()) {
                case 1:
                    medal = "🥇";
                    break;
                case 2:
                    medal = "🥈";
                    break;
                case 3:
                    medal = "🥉";
                    break;
                default:
                    medal = "  ";
            }

            String marker = score.getPseudo().equals(pseudo) ? " ← VOUS" : "";
            System.out.printf("%s %d. %-20s %3d points%s\n",
                medal, score.getRank(), score.getPseudo(), score.getScore(), marker);
        }

        System.out.println("\n" + "═".repeat(50));
        System.out.println("Merci d'avoir joué!");
    }

    /**
     * Afficher la matrice actuelle
     */
    private void displayMatrix() {
        try {
            MatrixRequest request = MatrixRequest.newBuilder()
                    .setSessionId(sessionId)
                    .build();

            MatrixResponse response = blockingStub.getMatrix(request);

            System.out.println("\n📊 MATRICE DU JEU:");
            printMatrix(response.getRowsList());

        } catch (Exception e) {
            System.err.println("Erreur lors de la récupération de la matrice: " + e.getMessage());
        }
    }

    /**
     * Afficher la matrice formatée
     */
    private void printMatrix(List<String> rows) {
        System.out.println("   ┌" + "─".repeat(30) + "┐");
        for (String row : rows) {
            System.out.println(row);
        }
        System.out.println("   └" + "─".repeat(30) + "┘");
    }

    /**
     * Afficher les scores
     */
    private void displayScores(List<PlayerScore> scores) {
        if (scores.isEmpty()) {
            return;
        }

        System.out.println("\n📊 SCORES ACTUELS:");
        System.out.println("─".repeat(40));

        for (PlayerScore score : scores) {
            String marker = score.getPseudo().equals(pseudo) ? " ← VOUS" : "";
            System.out.printf("%d. %-20s %3d points%s\n",
                score.getRank(), score.getPseudo(), score.getScore(), marker);
        }

        System.out.println("─".repeat(40));
    }

    /**
     * Point d'entrée principal
     */
    public static void main(String[] args) {
        String host = "localhost";
        int port = 50051;

        if (args.length > 0) {
            host = args[0];
        }
        if (args.length > 1) {
            port = Integer.parseInt(args[1]);
        }

        WordGuessClient client = new WordGuessClient(host, port);

        try {
            client.play();
        } catch (Exception e) {
            System.err.println("Erreur fatale: " + e.getMessage());
            e.printStackTrace();
        } finally {
            try {
                client.shutdown();
            } catch (InterruptedException e) {
                System.err.println("Erreur lors de la fermeture: " + e.getMessage());
            }
        }
    }
}

