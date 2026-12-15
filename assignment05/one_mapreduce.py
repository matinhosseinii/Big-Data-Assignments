"""Dense rectangular matrix multiplication with one logical MapReduce phase."""


def multiply(sc, A, B):
    if (not A or not B or not B[0] or
            any(len(row) != len(B) for row in A) or
            any(len(row) != len(B[0]) for row in B)):
        raise ValueError("Expected nonempty, rectangular, compatible matrices")
    m, n = len(A), len(B[0])
    elements = ([('A', i, k, value) for i, row in enumerate(A)
                 for k, value in enumerate(row)] +
                [('B', k, j, value) for k, row in enumerate(B)
                 for j, value in enumerate(row)])

    def mapper(element):
        tag, row, col, value = element
        if tag == 'A':
            return [((row, j), ('A', col, value)) for j in range(n)]
        return [((i, col), ('B', row, value)) for i in range(m)]

    def reducer(values):
        a, b = {}, {}
        for tag, k, value in values:
            (a if tag == 'A' else b)[k] = value
        return sum(value * b[k] for k, value in a.items())

    cells = (sc.parallelize(elements).flatMap(mapper)
             .groupByKey().mapValues(reducer).collect())
    result = [[0] * n for _ in range(m)]
    for (i, j), value in cells:
        result[i][j] = value
    return result


if __name__ == '__main__':
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.master('local[*]').appName('OneMapReduce').getOrCreate()
    spark.sparkContext.setLogLevel('ERROR')
    try:
        A = [[1, 2], [3, 4]]
        B = [[5, 6], [7, 8]]
        for row in multiply(spark.sparkContext, A, B):
            print(row)
    finally:
        spark.stop()
