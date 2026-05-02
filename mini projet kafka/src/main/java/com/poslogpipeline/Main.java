package com.poslogpipeline;

/**
 * Point d'entree initial du projet.
 */
public class Main {
    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            printUsage();
            return;
        }

        String mode = AppConfig.normalizeArg(args[0]);
        if ("simulateur".equals(mode)) {
            new SimulateurCaisse(AppConfig.load()).run();
            return;
        }
        if ("chiffreaffaires".equals(mode)) {
            new ChiffreAffairesParVille(AppConfig.load()).run();
            return;
        }
        if ("detecteur".equals(mode)) {
            new DetecteurAnomalies(AppConfig.load()).run();
            return;
        }

        printUsage();
    }

    private static void printUsage() {
        System.out.println("Usage: mvn -q exec:java -Dexec.args=\"simulateur|chiffreAffaires|detecteur\"");
    }
}
