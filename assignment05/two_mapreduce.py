"""Dense rectangular matrix multiplication with two logical MapReduce phases."""
from operator import add


def multiply(sc, A, B):
    if (not A or not B or not B[0] or
            any(len(row) != len(B) for row in A) or
            any(len(row) != len(B[0]) for row in B)):
        raise ValueError("Expected nonempty, rectangular, compatible matrices")
    m, n = len(A), len(B[0])
    elements = ([(k, ('A', i, value)) for i, row in enumerate(A)
                 for k, value in enumerate(row)] +
                [(k, ('B', j, value)) for k, row in enumerate(B)
                 for j, value in enumerate(row)])

    def partial_products(group):
        _, values = group
        a, b = [], []
        for tag, index, value in values:
            (a if tag == 'A' else b).append((index, value))
        return [((i, j), x * y) for i, x in a for j, y in b]

    # Phase 1: group by shared index k and emit partial products.
    partials = sc.parallelize(elements).groupByKey().flatMap(partial_products)
    # Phase 2: shuffle by output coordinates and sum partial products.
    cells = partials.reduceByKey(add).collect()
    result = [[0] * n for _ in range(m)]
    for (i, j), value in cells:
        result[i][j] = value
    return result


if __name__ == '__main__':
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.master('local[*]').appName('TwoMapReduce').getOrCreate()
    spark.sparkContext.setLogLevel('ERROR')
    try:
        A = [[1, 2], [3, 4]]
        B = [[5, 6], [7, 8]]
        for row in multiply(spark.sparkContext, A, B):
            print(row)
    finally:
        spark.stop()
