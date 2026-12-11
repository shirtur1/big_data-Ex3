import sys
from pyspark import SparkContext, SparkConf

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: wordcount <input_folder>", file=sys.stderr)
        sys.exit(-1)

    conf = SparkConf().setAppName("python-longest-word")
    sc = SparkContext(conf=conf)

    text_file = sc.textFile("s3a://" + sys.argv[1])

    longest_word = text_file.flatMap(lambda line: line.split(" ")) \
                            .map(lambda word: word.rstrip(",.")) \
                            .filter(lambda word: word.isalpha()) \
                            .reduce(lambda w1, w2: w1 if len(w1) >= len(w2) else w2)

    print("--------------------------------------------")
    print(f"Longest word: {longest_word} (Length: {len(longest_word)})")
    print("--------------------------------------------")
