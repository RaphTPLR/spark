import re
import sys

from pyspark import SparkConf, SparkContext
from pyspark.storagelevel import StorageLevel


def lire_ligne(ligne):
    champs = ligne.split()
    if len(champs) != 4:
        return []
    projet, titre, vues, _ = champs
    if projet not in ("fr", "fr.m") or titre == "-" or ":" in titre:
        return []
    try:
        return [(titre, int(vues))]
    except ValueError:
        return []


def main():
    if len(sys.argv) != 2 or not re.fullmatch(r"\d{8}", sys.argv[1]):
        sys.exit("Usage : pages_fr.py AAAAMMJJ")

    jour = sys.argv[1]
    conf = SparkConf().setAppName("Wikipedia FR - " + jour).setMaster(
        "spark://spark-master:7077"
    )
    sc = SparkContext(conf=conf)
    try:
        chemin = "/work/data/pageviews/{0}/pageviews-{0}-*.gz".format(jour)
        articles = sc.textFile(chemin).flatMap(lire_ligne)
        par_titre = articles.reduceByKey(lambda a, b: a + b).persist(
            StorageLevel.MEMORY_AND_DISK
        )
        try:
            q1 = par_titre.count()
            q2 = par_titre.values().fold(0, lambda a, b: a + b)
            q3 = par_titre.takeOrdered(10, key=lambda item: (-item[1], item[0]))
            q4 = sorted(
                par_titre.map(lambda item: (len(item[0].split("_")), item[1]))
                .reduceByKey(lambda a, b: a + b)
                .collect()
            )

            print("Q1 - Pages distinctes : {}".format(q1))
            print("Q2 - Vues totales : {}".format(q2))
            print("Q3 - Top 10 des articles :")
            for rang, (titre, vues) in enumerate(q3, 1):
                print("  {}. {} : {}".format(rang, titre, vues))
            print("Q4 - Vues par nombre de mots dans le titre :")
            for mots, vues in q4:
                print("  {} mot(s) : {}".format(mots, vues))
        finally:
            par_titre.unpersist()
    finally:
        sc.stop()


if __name__ == "__main__":
    main()
