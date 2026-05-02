package tn.utm.kafka;

import java.util.List;

public class EvenementPOS {
    private String type;       // VENTE, RETOUR, OUVERTURE
    private String idCaisse;
    private String ville;
    private String timestamp;
    private double montant;
    private List<String> produits;

    public EvenementPOS() {}

    public EvenementPOS(String type, String idCaisse, String ville,
                        String timestamp, double montant, List<String> produits) {
        this.type = type;
        this.idCaisse = idCaisse;
        this.ville = ville;
        this.timestamp = timestamp;
        this.montant = montant;
        this.produits = produits;
    }

    public String getType()           { return type; }
    public String getIdCaisse()       { return idCaisse; }
    public String getVille()          { return ville; }
    public String getTimestamp()      { return timestamp; }
    public double getMontant()        { return montant; }
    public List<String> getProduits() { return produits; }

    public void setType(String type)             { this.type = type; }
    public void setIdCaisse(String idCaisse)     { this.idCaisse = idCaisse; }
    public void setVille(String ville)           { this.ville = ville; }
    public void setTimestamp(String timestamp)   { this.timestamp = timestamp; }
    public void setMontant(double montant)       { this.montant = montant; }
    public void setProduits(List<String> p)      { this.produits = p; }

    @Override
    public String toString() {
        return String.format("[%s] %s | %s | %.2f DT", type, idCaisse, ville, montant);
    }
}