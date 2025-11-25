package server;

/**
 * Classe représentant une session de joueur
 */
public class PlayerSession {
    private final String sessionId;
    private final String pseudo;
    private int score;

    public PlayerSession(String sessionId, String pseudo) {
        this.sessionId = sessionId;
        this.pseudo = pseudo;
        this.score = 0;
    }

    public String getSessionId() {
        return sessionId;
    }

    public String getPseudo() {
        return pseudo;
    }

    public int getScore() {
        return score;
    }

    public void addPoints(int points) {
        this.score += points;
    }

    @Override
    public String toString() {
        return "PlayerSession{" +
                "pseudo='" + pseudo + '\'' +
                ", score=" + score +
                '}';
    }
}

