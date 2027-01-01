<!--
 ! Licensed to the Apache Software Foundation (ASF) under one
 ! or more contributor license agreements.  See the NOTICE file
 ! distributed with this work for additional information
 ! regarding copyright ownership.  The ASF licenses this file
 ! to you under the Apache License, Version 2.0 (the
 ! "License"); you may not use this file except in compliance
 ! with the License.  You may obtain a copy of the License at
 !
 !   http://www.apache.org/licenses/LICENSE-2.0
 !
 ! Unless required by applicable law or agreed to in writing,
 ! software distributed under the License is distributed on an
 ! "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 ! KIND, either express or implied.  See the License for the
 ! specific language governing permissions and limitations
 ! under the License.
 !-->

## <a id="AggregateFunctions">Aggregate Functions (Array Functions) </a> ##

This section contains detailed descriptions of the built-in aggregate functions in the query language.

The query language also supports standard SQL aggregate functions (e.g., `MIN`, `MAX`, `SUM`, `COUNT`, and `AVG`).
Note that these are not real functions in the query language, but just syntactic sugars over corresponding
builtin aggregate functions (e.g., `ARRAY_MIN`, `ARRAY_MAX`,
`ARRAY_SUM`, `ARRAY_COUNT`, and `ARRAY_AVG`).
Refer to [Aggregation Pseudo-Functions](manual.html#Aggregation_PseudoFunctions) for details.

The `DISTINCT` keyword may be used with built-in aggregate functions and standard SQL aggregate functions.
It may also be used with aggregate functions used as window functions.
It determines whether the function aggregates all values in the group, or distinct values only.
Refer to [Function Calls](manual.html#Function_call_expressions) for details.

Aggregate functions may be used as window functions when they are used with an OVER clause.
Refer to [OVER Clauses](manual.html#Over_clauses) for details.

### array_count ###
 * Syntax:

        array_count(collection)

 * Gets the number of non-null and non-missing items in the given collection.
 * Arguments:
    * `collection` could be:
        * an `array` or `multiset` to be counted,
        * or, a `null` value,
        * or, a `missing` value.
 * Return Value:
    * a `bigint` value representing the number of non-null and non-missing items in the given collection,
    * `0` is returned if the input is `null` or `missing`,
    * `0` is returned if the input is not an array or a multiset.

 * Example:

        array_count( ['hello', 'world', 1, 2, 3, null, missing] );


 * The expected result is:

        5


### array_avg ###

 * Syntax:

        array_avg(num_collection)

 * Gets the average value of the non-null and non-missing numeric items in the given collection.
 * Arguments:
    * `num_collection` could be:
        * an `array` or `multiset` containing numeric values, `null`s or `missing`s,
        * or, a `null` value,
        * or, a `missing` value.
 * Return Value:
    * a `double` value representing the average of the non-null and non-missing numbers in the given collection,
    * `null` is returned if the input is `null` or `missing`,
    * `null` is returned if the given collection does not contain any non-null and non-missing items,
    * `null` is returned if the input is not an array or a multiset,
    * any other non-numeric value in the input collection will be ignored.

 * Example:

        array_avg( [1.2, 2.3, 3.4, 0, null] );

 * The expected result is:

        1.725


### array_sum ###
 * Syntax:

        array_sum(num_collection)

 * Gets the sum of non-null and non-missing items in the given collection.
 * Arguments:
    * `num_collection` could be:
        * an `array` or `multiset` containing numeric values, `null`s or `missing`s,
        * or, a `null` value,
        * or, a `missing` value.
 * Return Value:
    * the sum of the non-null and non-missing numbers in the given collection.
      The returning type is decided by the item type with the highest
      order in the numeric type promotion order (`tinyint`-> `smallint`->`integer`->`bigint`->`float`->`double`) among
      items.
    * `null` is returned if the input is `null` or `missing`,
    * `null` is returned if the given collection does not contain any non-null and non-missing items,
    * `null` is returned if the input is not an array or a multiset,
    * any other non-numeric value in the input collection will be ignored.

 * Example:

        array_sum( [1.2, 2.3, 3.4, 0, null, missing] );

 * The expected result is:

        6.9


### array_min ###
 * Syntax:

        array_min(num_collection)

 * Gets the min value of non-null and non-missing comparable items in the given collection.
 * Arguments:
    * `num_collection` could be:
        * an `array` or `multiset`,
        * or, a `null` value,
        * or, a `missing` value.
 * Return Value:
    * the min value of non-null and non-missing values in the given collection.
      The returning type is decided by the item type with the highest order in the
      type promotion order (`tinyint`-> `smallint`->`integer`->`bigint`->`float`->`double`) among numeric items.
    * `null` is returned if the input is `null` or `missing`,
    * `null` is returned if the given collection does not contain any non-null and non-missing items,
    * `null` is returned if there are incomparable items in the input array or multiset,
    * `null` is returned if the input is not an array or a multiset.

 * Example:

        array_min( [1.2, 2.3, 3.4, 0, null, missing] );

 * The expected result is:

        0.0


### array_max ###
 * Syntax:

        array_max(num_collection)

 * Gets the max value of the non-null and non-missing comparable items in the given collection.
 * Arguments:
    * `num_collection` could be:
        * an `array` or `multiset`,
        * or, a `null` value,
        * or, a `missing` value.
 * Return Value:
    * the max value of non-null and non-missing numbers in the given collection.
      The returning type is decided by the item type with the highest order in the
      type promotion order (`tinyint`-> `smallint`->`integer`->`bigint`->`float`->`double`) among numeric items.
    * `null` is returned if the input is `null` or `missing`,
    * `null` is returned if the given collection does not contain any non-null and non-missing items,
    * `null` is returned if there are incomparable items in the input array or multiset,
    * `null` is returned if the input is not an array or a multiset.

 * Example:

        array_max( [1.2, 2.3, 3.4, 0, null, missing] );

 * The expected result is:

        3.4


### array_median ###
 * Syntax:

        array_median(num_collection)

 * Gets the median value of the numeric items in the given collection, ignoring null, missing, and non-numeric items.

   The function starts by sorting the numeric items.

     - If there is an odd number of numeric items, the function returns the item that is exactly in the middle of the range: that is, it has the same number of items before and after.
     - If there is an even number of numeric items, the function returns the mean of the two items that are exactly in the middle of the range.

 * Note: You cannot use the `DISTINCT` keyword with this function, or with the `median` aggregation pseudo-function.
   The `median` aggregation pseudo-function does support the `FILTER` clause.
   There is no `strict_median` function corresponding to this function.
 * Arguments:
    * `num_collection` could be:
        * an `array` or `multiset` of numbers,
        * or, a `null` value,
        * or, a `missing` value.
 * Clauses: When used as a window function, this function supports the [Window Partition Clause](manual.html#Window_partition_clause), but not the [Window Order Clause](manual.html#Window_order_clause) or the [Window Frame Clause](manual.html#Window_frame_clause).
 * Return Value:
    * a `double` value representing the median of the numeric items in the given collection,
    * `null` is returned if the input is `null` or `missing`,
    * `null` is returned if the given collection does not contain any numeric items,
    * `null` is returned if the input is not an array or a multiset,
    * any other non-numeric value in the input collection will be ignored.
 * Example:

       { "v1": array_median( [1.2, 2.3, 3.4, 0, null, missing],
         "v2": array_median( [1.2, 2.3, 3.4, 4.5, 0, null, missing] ) };

 * The expected result is:

       { "v1": 1.75,
         "v2": 2.3 }


### array_approx_count_distinct_theta ###
 * Syntax:

        array_approx_count_distinct_theta(collection)

 * Gets an estimate of the number of distinct non-null and non-missing items in the given collection, using a
   theta sketch. On large inputs it takes less memory and time than counting the distinct items exactly.

     - Up to K distinct items, where K is the `compiler.sketch.theta.k` parameter (2048 by default), the result is
       exact. Beyond that it is an estimate, with a relative standard error of about 1/sqrt(K): about 2.2% at the
       default K. See [Sketch Parameters](manual.html#Sketch_parameters).
     - Items are compared as `COUNT(DISTINCT ...)` compares them, with one difference: a `bigint` and a `double` that
       are equal only after the `bigint` is rounded to a `double` are two items here. For example,
       `[9007199254740993, 9007199254740992.0]` gives 2, where `COUNT(DISTINCT ...)` gives 1.

 * Note: You cannot use the `DISTINCT` keyword with this function, or with the `approx_count_distinct_theta`
   aggregation pseudo-function. The `approx_count_distinct_theta` aggregation pseudo-function does support the
   `FILTER` clause. There is no `strict_approx_count_distinct_theta` function corresponding to this function.
 * Arguments:
    * `collection` could be:
        * an `array` or `multiset`,
        * or, a `null` value,
        * or, a `missing` value.
 * Clauses: When used as a window function, this function supports the [Window Partition Clause](manual.html#Window_partition_clause), but not the [Window Order Clause](manual.html#Window_order_clause) or the [Window Frame Clause](manual.html#Window_frame_clause).
 * Return Value:
    * a `bigint` value estimating the number of distinct non-null and non-missing items in the given collection,
    * `0` is returned if the input is `null` or `missing`,
    * `0` is returned if the input is not an array or a multiset.

 * Example:

        array_approx_count_distinct_theta( [1, 2, 2, 3, null, missing, 1.0] );

 * The expected result is:

        3

### array_approx_percentile ###
* Syntax:

       array_approx_percentile(num_collection, percentile)

* Gets an approximate percentile of the numeric items in the given collection, ignoring null, missing, and
  non-numeric items. The items go into a KLL sketch, a summary of fixed size, so the function uses little memory
  however many items there are, at the cost of an approximate answer.

   - The answer is one of the numeric items converted to `double`, never an average of two: it is the smallest item
     whose rank (the fraction of items less than or equal to it) is at least `percentile`. So `percentile` 0 gives
     the smallest item and 1 the largest. With an even number of items, 0.5 gives the lower of the two middle items,
     where `array_median` gives their mean.
   - When there are no more items than the sketch size K, the answer is exact, apart from the conversion to
     `double`. Otherwise its rank is within about 1.33% of `percentile` at the default K of 200 (with 99%
     confidence). K is the `compiler.sketch.kll.k` parameter (8 to 65535), which a query can set with a `SET`
     statement; a larger K is more accurate and uses more memory. A query whose K needs more memory than `compiler.sketch.memory` fails.
   - Beyond K items the sketch stays within its size by discarding items at random, so the same query over the
     same data can return a different answer each time it runs.
   - Every item, `bigint` included, is converted to `double`, and the answer is a `double`. A `double` cannot hold
     every integer beyond 2^53 (9007199254740992), so such integers can be rounded: different items can become the
     same value, and the answer can differ from every item in the collection. Do not use this function to pick out
     an exact large integer, such as an ID.
   - `NaN` items are ignored; infinite items are counted.

* Note: You cannot use the `DISTINCT` keyword with this function, or with the `approx_percentile` aggregation
  pseudo-function. The `approx_percentile` aggregation pseudo-function does support the `FILTER` clause.
  There is no `strict_approx_percentile` function corresponding to this function.
  In the pseudo-function, `percentile` is evaluated once per group, so it can use group keys and variables defined
  outside the aggregation, but not the values being aggregated.
* Arguments:
   * `num_collection` could be:
      * an `array` or `multiset` of numbers,
      * or, a `null` value,
      * or, a `missing` value.
   * `percentile`: a number from 0 to 1.
* Clauses: When used as a window function, this function supports the [Window Partition Clause](manual.html#Window_partition_clause), but not the [Window Order Clause](manual.html#Window_order_clause) or the [Window Frame Clause](manual.html#Window_frame_clause).
* Return Value:
   * a `double` value representing the approximate percentile of the numeric items in the given collection; integers
     beyond 2^53 can lose precision,
   * `null` is returned if the input is `null` or `missing`,
   * `null` is returned if the given collection does not contain any numeric items,
   * `null` is returned if the input is not an array or a multiset,
   * `null` is returned if `percentile` is `null`, and `missing` if it is `missing`,
   * `null` is returned, with a warning, if `percentile` is not a number or is outside 0 to 1; if it is a constant
     outside 0 to 1, the query fails instead,
   * any other non-numeric value in the input collection will be ignored.
* Example:

      { "v1": array_approx_percentile( [3, 1, "a", 2, null], 0.5 ),
        "v2": array_approx_percentile( [1, 2, 3, 4], 0.5 ),
        "v3": array_approx_percentile( [1, 2, 3, 4], 1 ) };

* The expected result is:

      { "v1": 2.0,
        "v2": 2.0,
        "v3": 4.0 }

### array_quantile_exact ###
 * Syntax:

        array_quantile_exact(num_collection, level)

 * Gets the quantile at `level` of the numeric items in the given collection, ignoring null, missing, and
   non-numeric items.

   The function starts by sorting the numeric items. Then, with `n` numeric items:

     - The function returns the item at position `floor(level * n)`, counting from 0
       (the last item when that position is past the end).

   The `quantile_exact_high` aggregation pseudo-function is another name for `quantile_exact`.
   It has no `array_` form.

 * Note: You cannot use the `DISTINCT` keyword with this function, or with the corresponding aggregation
   pseudo-function. The aggregation pseudo-function does support the `FILTER` clause.
   There is no `strict_` function corresponding to this function.
   This function cannot be used as a window function.
 * Arguments:
    * `num_collection` could be:
        * an `array` or `multiset` of numbers,
        * or, a `null` value,
        * or, a `missing` value.
    * `level`: a constant number from 0 to 1. Any other level is an error.
 * Return Value:
    * a `double` value representing the quantile of the numeric items in the given collection,
    * `null` is returned if the input is `null` or `missing`,
    * `null` is returned if the given collection does not contain any numeric items,
    * `null` is returned if the input is not an array or a multiset,
    * any other non-numeric value in the input collection will be ignored.
 * Example:

       { "v1": array_quantile_exact( [10, 20, 30, 40], 0.5 ) };

 * The expected result is:

       { "v1": 30.0 }


### array_stddev_samp ###

 * Syntax:

        array_stddev_samp(num_collection)

 * Gets the sample standard deviation value of the non-null and non-missing numeric items in the given collection.
 * Arguments:
    * `num_collection` could be:
        * an `array` or `multiset` containing numeric values, `null`s or `missing`s,
        * or, a `null` value,
        * or, a `missing` value.
 * Return Value:
    * a `double` value representing the sample standard deviation of the non-null and non-missing numbers in the given collection,
    * `null` is returned if the input is `null` or `missing`,
    * `null` is returned if the given collection does not contain any non-null and non-missing items,
    * `null` is returned if the input is not an array or a multiset,
    * any other non-numeric value in the input collection will cause a type error.

 * Example:

        array_stddev_samp( [1.2, 2.3, 3.4, 0, null] );

 * The expected result is:

        1.4591664287073858

### array_stddev_pop ###

 * Syntax:

        array_stddev_pop(num_collection)

 * Gets the population standard deviation value of the non-null and non-missing numeric items in the given collection.
 * Arguments:
    * `num_collection` could be:
        * an `array` or `multiset` containing numeric values, `null`s or `missing`s,
        * or, a `null` value,
        * or, a `missing` value.
 * Return Value:
    * a `double` value representing the population standard deviation of the non-null and non-missing numbers in the given collection,
    * `null` is returned if the input is `null` or `missing`,
    * `null` is returned if the given collection does not contain any non-null and non-missing items,
    * `null` is returned if the input is not an array or a multiset,
    * any other non-numeric value in the input collection will cause a type error.

 * Example:

        array_stddev_pop( [1.2, 2.3, 3.4, 0, null] );

 * The expected result is:

        1.2636751956100112

### array_var_samp ###

 * Syntax:

        array_var_samp(num_collection)

 * Gets the sample variance value of the non-null and non-missing numeric items in the given collection.
 * Arguments:
    * `num_collection` could be:
        * an `array` or `multiset` containing numeric values, `null`s or `missing`s,
        * or, a `null` value,
        * or, a `missing` value.
 * Return Value:
    * a `double` value representing the sample variance of the non-null and non-missing numbers in the given collection,
    * `null` is returned if the input is `null` or `missing`,
    * `null` is returned if the given collection does not contain any non-null and non-missing items,
    * `null` is returned if the input is not an array or a multiset,
    * any other non-numeric value in the input collection will cause a type error.

 * Example:

        array_var_samp( [1.2, 2.3, 3.4, 0, null] );

 * The expected result is:

        2.1291666666666664

### array_var_pop ###

 * Syntax:

        array_var_pop(num_collection)

 * Gets the population variance value of the non-null and non-missing numeric items in the given collection.
 * Arguments:
    * `num_collection` could be:
        * an `array` or `multiset` containing numeric values, `null`s or `missing`s,
        * or, a `null` value,
        * or, a `missing` value.
 * Return Value:
    * a `double` value representing the population variance of the non-null and non-missing numbers in the given collection,
    * `null` is returned if the input is `null` or `missing`,
    * `null` is returned if the given collection does not contain any non-null and non-missing items,
    * `null` is returned if the input is not an array or a multiset,
    * any other non-numeric value in the input collection will cause a type error.

 * Example:

        array_var_pop( [1.2, 2.3, 3.4, 0, null] );

 * The expected result is:

        1.5968749999999998

### array_skewness ###

 * Syntax:

        array_skewness(num_collection)

 * Gets the skewness value of the non-null and non-missing numeric items in the given collection.
 * Arguments:
    * `num_collection` could be:
        * an `array` or `multiset` containing numeric values, `null`s or `missing`s,
        * or, a `null` value,
        * or, a `missing` value.
 * Return Value:
    * a `double` value representing the skewness of the non-null and non-missing numbers in the given collection,
    * `null` is returned if the input is `null` or `missing`,
    * `null` is returned if the given collection does not contain any non-null and non-missing items,
    * `null` is returned if the input is not an array or a multiset,
    * any other non-numeric value in the input collection will cause a type error.

 * Example:

        array_skewness( [1.2, 2.3, 3.4, 0, null] );

 * The expected result is:

        -0.04808451539164242

### array_kurtosis ###

 * Syntax:

        array_kurtosis(num_collection)

 * Gets the kurtosis value from the normal distribution of the non-null and non-missing numeric items in the given collection.
 * Arguments:
    * `num_collection` could be:
        * an `array` or `multiset` containing numeric values, `null`s or `missing`s,
        * or, a `null` value,
        * or, a `missing` value.
 * Return Value:
    * a `double` value representing the kurtosis from a normal distribution of the non-null and non-missing numbers in the given collection,
    * `null` is returned if the input is `null` or `missing`,
    * `null` is returned if the given collection does not contain any non-null and non-missing items,
    * `null` is returned if the input is not an array or a multiset,
    * any other non-numeric value in the input collection will cause a type error.

 * Example:

        array_kurtosis( [1.2, 2.3, 3.4, 0, null] );

 * The expected result is:

        -1.342049701096427

### strict_count ###
 * Syntax:

        strict_count(collection)

 * Gets the number of items in the given collection.
 * Arguments:
    * `collection` could be:
        * an `array` or `multiset` containing the items to be counted,
        * or a `null` value,
        * or a `missing` value.
 * Return Value:
    * a `bigint` value representing the number of items in the given collection,
    * `0` is returned if the input is `null` or `missing`,
    * `0` is returned if the input is not an array or a multiset.

 * Example:

        strict_count( [1, 2, null, missing] );

 * The expected result is:

        4

### strict_avg ###
 * Syntax:

        strict_avg(num_collection)

 * Gets the average value of the numeric items in the given collection.
 * Arguments:
    * `num_collection` could be:
        * an `array` or `multiset` containing numeric values, `null`s or `missing`s,
        * or, a `null` value,
        * or, a `missing` value.
 * Return Value:
    * a `double` value representing the average of the numbers in the given collection,
    * `null` is returned if the input is `null` or `missing`,
    * `null` is returned if there is a `null` or `missing` in the input collection,
    * `null` is returned if the input is not an array or a multiset,
    * `null` is returned if there are any other non-numeric values in the input collection.

 * Example:

        strict_avg( [100, 200, 300] );

 * The expected result is:

        200.0

### strict_sum ###
 * Syntax:

        strict_sum(num_collection)

 * Gets the sum of the items in the given collection.
 * Arguments:
    * `num_collection` could be:
        * an `array` or `multiset` containing numeric values, `null`s or `missing`s,
        * or, a `null` value,
        * or, a `missing` value.
 * Return Value:
    * the sum of the numbers in the given collection. The returning type is decided by the item type with the highest
      order in the numeric type promotion order (`tinyint`-> `smallint`->`integer`->`bigint`->`float`->`double`) among
      items.
    * `null` is returned if the input is `null` or `missing`,
    * `null` is returned if there is a `null` or `missing` in the input collection,
    * `null` is returned if the input is not an array or a multiset,
    * `null` is returned if there are any other non-numeric values in the input collection.

 * Example:

        strict_sum( [100, 200, 300] );

 * The expected result is:

        600

### strict_min ###
 * Syntax:

        strict_min(num_collection)

 * Gets the min value of comparable items in the given collection.
 * Arguments:
    * `num_collection` could be:
        * an `array` or `multiset`,
        * or, a `null` value,
        * or, a `missing` value.
 * Return Value:
    * the min value of the given collection.
      The returning type is decided by the item type with the highest order in the type promotion order
      (`tinyint`-> `smallint`->`integer`->`bigint`->`float`->`double`) among numeric items.
    * `null` is returned if the input is `null` or `missing`,
    * `null` is returned if there is a `null` or `missing` in the input collection,
    * `null` is returned if there are incomparable items in the input array or multiset,
    * `null` is returned if the input is not an array or a multiset.

 * Example:

        strict_min( [10.2, 100, 5] );

 * The expected result is:

        5.0


### strict_max ###
 * Syntax:

        strict_max(num_collection)

 * Gets the max value of numeric items in the given collection.
 * Arguments:
    * `num_collection` could be:
        * an `array` or `multiset`,
        * or, a `null` value,
        * or, a `missing` value.
 * Return Value:
    * The max value of the given collection.
      The returning type is decided by the item type with the highest order in the type promotion order
      (`tinyint`-> `smallint`->`integer`->`bigint`->`float`->`double`) among numeric items.
    * `null` is returned if the input is `null` or `missing`,
    * `null` is returned if there is a `null` or `missing` in the input collection,
    * `null` is returned if there are incomparable items in the input array or multiset,
    * `null` is returned if the input is not an array or a multiset.

 * Example:

        strict_max( [10.2, 100, 5] );

 * The expected result is:

        100.0

### strict_stddev_samp ###
 * Syntax:

        strict_stddev_samp(num_collection)

 * Gets the sample standard deviation value of the numeric items in the given collection.
 * Arguments:
    * `num_collection` could be:
        * an `array` or `multiset` containing numeric values, `null`s or `missing`s,
        * or, a `null` value,
        * or, a `missing` value.
 * Return Value:
    * a `double` value representing the sample standard deviation of the numbers in the given collection,
    * `null` is returned if the input is `null` or `missing`,
    * `null` is returned if there is a `null` or `missing` in the input collection,
    * any other non-numeric value in the input collection will cause a type error.

 * Example:

        strict_stddev_samp( [100, 200, 300] );

 * The expected result is:

        100.0

### strict_stddev_pop ###
 * Syntax:

        strict_stddev_pop(num_collection)

 * Gets the population standard deviation value of the numeric items in the given collection.
 * Arguments:
    * `num_collection` could be:
        * an `array` or `multiset` containing numeric values, `null`s or `missing`s,
        * or, a `null` value,
        * or, a `missing` value.
 * Return Value:
    * a `double` value representing the population standard deviation of the numbers in the given collection,
    * `null` is returned if the input is `null` or `missing`,
    * `null` is returned if there is a `null` or `missing` in the input collection,
    * any other non-numeric value in the input collection will cause a type error.

 * Example:

        strict_stddev_pop( [100, 200, 300] );

 * The expected result is:

        81.64965809277261

### strict_var_samp ###
 * Syntax:

        strict_var_samp(num_collection)

 * Gets the sample variance value of the numeric items in the given collection.
 * Arguments:
    * `num_collection` could be:
        * an `array` or `multiset` containing numeric values, `null`s or `missing`s,
        * or, a `null` value,
        * or, a `missing` value.
 * Return Value:
    * a `double` value representing the sample variance of the numbers in the given collection,
    * `null` is returned if the input is `null` or `missing`,
    * `null` is returned if there is a `null` or `missing` in the input collection,
    * `null` is returned if the input is not an array or a multiset,
    * any other non-numeric value in the input collection will cause a type error.

 * Example:

        strict_var_samp( [100, 200, 300] );

 * The expected result is:

        10000.0

### strict_var_pop ###
 * Syntax:

        strict_var_pop(num_collection)

 * Gets the population variance value of the numeric items in the given collection.
 * Arguments:
    * `num_collection` could be:
        * an `array` or `multiset` containing numeric values, `null`s or `missing`s,
        * or, a `null` value,
        * or, a `missing` value.
 * Return Value:
    * a `double` value representing the population variance of the numbers in the given collection,
    * `null` is returned if the input is `null` or `missing`,
    * `null` is returned if there is a `null` or `missing` in the input collection,
    * `null` is returned if the input is not an array or a multiset,
    * any other non-numeric value in the input collection will cause a type error.

 * Example:

        strict_var_pop( [100, 200, 300] );

 * The expected result is:

        6666.666666666667

### strict_skewness ###
 * Syntax:

        strict_skewness(num_collection)

 * Gets the skewness value of the numeric items in the given collection.
 * Arguments:
    * `num_collection` could be:
        * an `array` or `multiset` containing numeric values, `null`s or `missing`s,
        * or, a `null` value,
        * or, a `missing` value.
 * Return Value:
    * a `double` value representing the skewness of the numbers in the given collection,
    * `null` is returned if the input is `null` or `missing`,
    * `null` is returned if there is a `null` or `missing` in the input collection,
    * `null` is returned if the input is not an array or a multiset,
    * any other non-numeric value in the input collection will cause a type error.

 * Example:

        strict_skewness( [100, 200, 300] );

 * The expected result is:

        0.0

### strict_kurtosis ###
 * Syntax:

        strict_kurtosis(num_collection)

 * Gets the kurtosis value from the normal distribution of the numeric items in the given collection.
 * Arguments:
    * `num_collection` could be:
        * an `array` or `multiset` containing numeric values, `null`s or `missing`s,
        * or, a `null` value,
        * or, a `missing` value.
 * Return Value:
    * a `double` value representing the kurtosis from a normal distribution of the numbers in the given collection,
    * `null` is returned if the input is `null` or `missing`,
    * `null` is returned if there is a `null` or `missing` in the input collection,
    * `null` is returned if the input is not an array or a multiset,
    * any other non-numeric value in the input collection will cause a type error.

 * Example:

        strict_kurtosis( [100, 200, 300] );

 * The expected result is:

        -1.5

