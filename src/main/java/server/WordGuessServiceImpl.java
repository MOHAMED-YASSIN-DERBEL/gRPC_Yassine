package server;

import com.wordguess.grpc.*;
import io.grpc.stub.StreamObserver;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;

/**
 * Implémentation du service WordGuess gRPC
 */
public class WordGuessServiceImpl extends WordGuessServiceGrpc.WordGuessServiceImplBase {

    // Données du jeu
    private final List<String> words;
    private final List<String> hints;
    private final String[][] matrix = new String[10][10];

    // Gestion des joueurs
    private final Map<String, PlayerSession> players;
    private final Map<String, StreamObserver<GameUpdate>> observers;

    // État du jeu
    private int currentRound = 0;
    private final Map<String, String> currentGuesses;
    private ScheduledExecutorService scheduler;
    private boolean gameStarted = false;
    private final Object gameLock = new Object();

    public WordGuessServiceImpl() {
        this.words = new ArrayList<>();
        this.hints = new ArrayList<>();
        this.players = new ConcurrentHashMap<>();
        this.observers = new ConcurrentHashMap<>();
        this.currentGuesses = new ConcurrentHashMap<>();

        // Charger les mots et indices
        loadWords();
        loadHints();
        initializeMatrix();

        System.out.println("WordGuessService initialisé avec " + words.size() + " mots");
    }

    /**
     * Enregistrer un nouveau joueur
     */
    @Override
    public void registerPlayer(RegisterRequest request, StreamObserver<RegisterResponse> responseObserver) {
        String pseudo = request.getPseudo();
        String sessionId = UUID.randomUUID().toString();

        PlayerSession player = new PlayerSession(sessionId, pseudo);
        players.put(sessionId, player);

        System.out.println("Nouveau joueur enregistré: " + pseudo + " (Session: " + sessionId + ")");

        RegisterResponse response = RegisterResponse.newBuilder()
                .setSuccess(true)
                .setSessionId(sessionId)
                .setMessage("Bienvenue " + pseudo + "! En attente d'autres joueurs...")
                .build();

        responseObserver.onNext(response);
        responseObserver.onCompleted();

        // Démarrer le jeu si c'est le premier joueur
        synchronized (gameLock) {
            if (!gameStarted && players.size() >= 1) {
                gameStarted = true;
                System.out.println("Démarrage du jeu avec " + players.size() + " joueur(s)");
                startGame();
            }
        }
    }

    /**
     * Récupérer l'état actuel de la matrice
     */
    @Override
    public void getMatrix(MatrixRequest request, StreamObserver<MatrixResponse> responseObserver) {
        List<String> rows = new ArrayList<>();

        synchronized (matrix) {
            for (int i = 0; i < 10; i++) {
                StringBuilder row = new StringBuilder(String.format("%2d ", (i + 1)));
                for (int j = 0; j < 10; j++) {
                    row.append(matrix[i][j]).append(" ");
                }
                rows.add(row.toString().trim());
            }
        }

        MatrixResponse response = MatrixResponse.newBuilder()
                .addAllRows(rows)
                .setCurrentRound(currentRound)
                .build();

        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }

    /**
     * Stream des mises à jour du jeu
     */
    @Override
    public void streamGameUpdates(StreamRequest request, StreamObserver<GameUpdate> responseObserver) {
        String sessionId = request.getSessionId();

        if (!players.containsKey(sessionId)) {
            responseObserver.onError(new IllegalArgumentException("Session invalide"));
            return;
        }

        observers.put(sessionId, responseObserver);
        System.out.println("Stream activé pour: " + players.get(sessionId).getPseudo());
    }

    /**
     * Soumettre une proposition
     */
    @Override
    public void submitGuess(GuessRequest request, StreamObserver<GuessResponse> responseObserver) {
        String sessionId = request.getSessionId();
        int roundNumber = request.getRoundNumber();
        String guessedWord = request.getGuessedWord().toUpperCase().trim();

        PlayerSession player = players.get(sessionId);

        if (player == null) {
            responseObserver.onError(new IllegalArgumentException("Session invalide"));
            return;
        }

        if (roundNumber != currentRound) {
            GuessResponse response = GuessResponse.newBuilder()
                    .setCorrect(false)
                    .setMessage("Cette manche est terminée")
                    .setCurrentScore(player.getScore())
                    .build();
            responseObserver.onNext(response);
            responseObserver.onCompleted();
            return;
        }

        // Vérifier si le joueur a déjà proposé
        if (currentGuesses.containsKey(sessionId)) {
            GuessResponse response = GuessResponse.newBuilder()
                    .setCorrect(false)
                    .setMessage("Vous avez déjà soumis une réponse pour cette manche")
                    .setCurrentScore(player.getScore())
                    .build();
            responseObserver.onNext(response);
            responseObserver.onCompleted();
            return;
        }

        String correctWord = words.get(currentRound - 1);
        boolean correct = guessedWord.equals(correctWord);

        if (correct) {
            player.addPoints(10);
            currentGuesses.put(sessionId, guessedWord);
            System.out.println(player.getPseudo() + " a trouvé le mot: " + correctWord);
        } else {
            currentGuesses.put(sessionId, guessedWord);
        }

        GuessResponse response = GuessResponse.newBuilder()
                .setCorrect(correct)
                .setMessage(correct ? "Bravo! Mot correct!" : "Incorrect, réessayez!")
                .setCurrentScore(player.getScore())
                .build();

        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }

    /**
     * Récupérer les scores
     */
    @Override
    public void getScores(ScoreRequest request, StreamObserver<ScoreResponse> responseObserver) {
        List<PlayerScore> scores = getPlayerScores();

        ScoreResponse response = ScoreResponse.newBuilder()
                .addAllScores(scores)
                .build();

        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }

    /**
     * Charger les mots depuis le fichier
     */
    private void loadWords() {
        try (InputStream is = getClass().getClassLoader().getResourceAsStream("words.txt");
             BufferedReader reader = new BufferedReader(new InputStreamReader(is))) {

            String line;
            while ((line = reader.readLine()) != null) {
                words.add(line.trim().toUpperCase());
            }
        } catch (IOException e) {
            System.err.println("Erreur lors du chargement des mots: " + e.getMessage());
        }
    }

    /**
     * Charger les indices depuis le fichier
     */
    private void loadHints() {
        try (InputStream is = getClass().getClassLoader().getResourceAsStream("indications.txt");
             BufferedReader reader = new BufferedReader(new InputStreamReader(is))) {

            String line;
            while ((line = reader.readLine()) != null) {
                hints.add(line.trim());
            }
        } catch (IOException e) {
            System.err.println("Erreur lors du chargement des indices: " + e.getMessage());
        }
    }

    /**
     * Initialiser la matrice avec des astérisques
     */
    private void initializeMatrix() {
        synchronized (matrix) {
            for (int i = 0; i < 10; i++) {
                int wordLength = words.get(i).length();
                for (int j = 0; j < 10; j++) {
                    if (j < wordLength) {
                        matrix[i][j] = "*";
                    } else {
                        matrix[i][j] = " ";
                    }
                }
            }
        }
    }

    /**
     * Démarrer le jeu
     */
    private void startGame() {
        scheduler = Executors.newScheduledThreadPool(1);

        // Attendre 5 secondes avant de commencer
        scheduler.schedule(() -> {
            startNewRound();
        }, 5, TimeUnit.SECONDS);
    }

    /**
     * Démarrer une nouvelle manche
     */
    private void startNewRound() {
        currentRound++;
        currentGuesses.clear();

        if (currentRound > 10) {
            endGame();
            return;
        }

        String hint = hints.get(currentRound - 1);

        System.out.println("\n=== MANCHE " + currentRound + " ===");
        System.out.println("Indice: " + hint);

        // Créer l'update
        GameUpdate update = GameUpdate.newBuilder()
                .setType(UpdateType.NEW_ROUND)
                .setRoundNumber(currentRound)
                .setHint(hint)
                .addAllMatrixRows(getMatrixRows())
                .setMessage("Manche " + currentRound + " commence!")
                .build();

        broadcastUpdate(update);

        // Programmer la fin de la manche après 60 secondes
        scheduler.schedule(this::endRound, 60, TimeUnit.SECONDS);
    }

    /**
     * Terminer la manche actuelle
     */
    private void endRound() {
        String correctWord = words.get(currentRound - 1);

        // Vérifier qui a trouvé
        List<String> winners = new ArrayList<>();
        boolean wordFound = false;

        for (Map.Entry<String, String> entry : currentGuesses.entrySet()) {
            if (entry.getValue().equals(correctWord)) {
                PlayerSession player = players.get(entry.getKey());
                winners.add(player.getPseudo());
                wordFound = true;
            }
        }

        // Révéler le mot dans la matrice
        synchronized (matrix) {
            String suffix = wordFound ? " (C)" : " (S)";
            String displayWord = correctWord + suffix;

            for (int j = 0; j < 10; j++) {
                if (j < displayWord.length()) {
                    matrix[currentRound - 1][j] = String.valueOf(displayWord.charAt(j));
                } else {
                    matrix[currentRound - 1][j] = " ";
                }
            }
        }

        System.out.println("Manche " + currentRound + " terminée. Mot: " + correctWord +
                          (wordFound ? " (Trouvé par: " + String.join(", ", winners) + ")" : " (Non trouvé)"));

        // Créer l'update de résultat
        GameUpdate update = GameUpdate.newBuilder()
                .setType(UpdateType.ROUND_RESULT)
                .setRoundNumber(currentRound)
                .setRevealedWord(correctWord)
                .setWordFound(wordFound)
                .addAllWinners(winners)
                .addAllMatrixRows(getMatrixRows())
                .addAllFinalScores(getPlayerScores())
                .setMessage(wordFound ?
                    "Mot trouvé par: " + String.join(", ", winners) :
                    "Personne n'a trouvé le mot")
                .build();

        broadcastUpdate(update);

        // Programmer la prochaine manche après 5 secondes
        scheduler.schedule(this::startNewRound, 5, TimeUnit.SECONDS);
    }

    /**
     * Terminer le jeu
     */
    private void endGame() {
        System.out.println("\n=== FIN DU JEU ===");

        List<PlayerScore> finalScores = getPlayerScores();

        System.out.println("Classement final:");
        for (PlayerScore score : finalScores) {
            System.out.println(score.getRank() + ". " + score.getPseudo() + ": " + score.getScore() + " points");
        }

        GameUpdate update = GameUpdate.newBuilder()
                .setType(UpdateType.GAME_END)
                .addAllFinalScores(finalScores)
                .addAllMatrixRows(getMatrixRows())
                .setMessage("Jeu terminé! Merci d'avoir joué!")
                .build();

        broadcastUpdate(update);

        // Fermer tous les streams
        for (StreamObserver<GameUpdate> observer : observers.values()) {
            try {
                observer.onCompleted();
            } catch (Exception e) {
                System.err.println("Erreur lors de la fermeture du stream: " + e.getMessage());
            }
        }

        observers.clear();
        scheduler.shutdown();
    }

    /**
     * Envoyer une mise à jour à tous les clients
     */
    private void broadcastUpdate(GameUpdate update) {
        List<String> toRemove = new ArrayList<>();

        for (Map.Entry<String, StreamObserver<GameUpdate>> entry : observers.entrySet()) {
            try {
                entry.getValue().onNext(update);
            } catch (Exception e) {
                System.err.println("Erreur lors de l'envoi à " + entry.getKey() + ": " + e.getMessage());
                toRemove.add(entry.getKey());
            }
        }

        // Retirer les observers en erreur
        for (String sessionId : toRemove) {
            observers.remove(sessionId);
        }
    }

    /**
     * Obtenir les lignes de la matrice
     */
    private List<String> getMatrixRows() {
        List<String> rows = new ArrayList<>();

        synchronized (matrix) {
            for (int i = 0; i < 10; i++) {
                StringBuilder row = new StringBuilder(String.format("%2d ", (i + 1)));
                for (int j = 0; j < 10; j++) {
                    row.append(matrix[i][j]).append(" ");
                }
                rows.add(row.toString().trim());
            }
        }

        return rows;
    }

    /**
     * Obtenir les scores triés
     */
    private List<PlayerScore> getPlayerScores() {
        List<PlayerScore> scores = players.values().stream()
                .sorted((p1, p2) -> Integer.compare(p2.getScore(), p1.getScore()))
                .map(p -> PlayerScore.newBuilder()
                        .setPseudo(p.getPseudo())
                        .setScore(p.getScore())
                        .build())
                .collect(Collectors.toList());

        // Ajouter les rangs
        List<PlayerScore> rankedScores = new ArrayList<>();
        for (int i = 0; i < scores.size(); i++) {
            PlayerScore score = scores.get(i);
            rankedScores.add(PlayerScore.newBuilder()
                    .setPseudo(score.getPseudo())
                    .setScore(score.getScore())
                    .setRank(i + 1)
                    .build());
        }

        return rankedScores;
    }
}

