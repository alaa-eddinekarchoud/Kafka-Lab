package com.poslogpipeline;

import java.time.Instant;
import java.util.List;

/**
 * Modele d'un evenement emmis par une caisse POS.
 */
public class PosEvent {
    public String type;
    public String idCaisse;
    public String ville;
    public Instant timestamp;
    public double montant;
    public List<String> produits;

    public PosEvent() {
        // Constructeur vide pour la deserialisation JSON
    }

    public PosEvent(String type, String idCaisse, String ville, Instant timestamp, double montant, List<String> produits) {
        this.type = type;
        this.idCaisse = idCaisse;
        this.ville = ville;
        this.timestamp = timestamp;
        this.montant = montant;
        this.produits = produits;
    }
}
