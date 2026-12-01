

## Predictive Modeling & Machine Learning

We created a machine learning model that looks at one week of data for a dyad, meaning a pair of countries such as China and the United States, and predicts whether material conflict between them will increase sharply the following week. We ran it in sample mode on one month of data, which covered three full weeks and 2,019 dyads.

### 4.1 Target Variable Definition

Material conflict entails incidents with `QuadClass = 4` [1], [2]. The baseline for each dyad and week is the average number of material conflict events during this week and the previous three weeks. A week is classified as a sharp increase if the next week's count of material conflict is at least 1.5 times the baseline and at least 3 more than the baseline. While the ratio is based on the thumb rule of each dyad's average (a rise from 100 to 120 is normal for an active dyad while 2 to 12 is not), the minimum of 3 events ensures that small changes (from 0 to 1) are not considered as sharp increases. From the 4,038 dyad-weeks labeled in our data, 495 (12.3%) were sharp increases, hence there is imbalance in the classes.

### 4.2 Feature Engineering and Leakage Prevention

The complete design has 24 features all coming either this week or earlier. They include tone calculated on the basis of three metrics, the difference between the tone of the previous week and relative to the last four weeks, Goldstein score average, events and mentions count, and the conflict history of the dyad lately.

We implemented four strategies to prevent data leakage.
1. Numbers from next week are considered only for the label creation.
2. Splitting is based on time. The latest 25% of weeks are included in the test set, and the gap week preceding them is ignored.
3. Imputation and scaling are parts of the MLlib pipeline and thus done using only training data.
4. Cross-validation folds are blocks of weeks, set with the `foldCol` parameter [6], because random folds would let the model
   validate on weeks between its training weeks [8].

With just two labelled weeks available, we were unable to apply all of these strategies for the sample run (Table 4.1).

**Table 4.1.** Full-year design compared with the one-month sample run.

| | Full-year design | One-month sample run |
| --- | --- | --- |
| Train / gap / test | About 36 / 1 / 13 weeks | 1 / 0 / 1 week (2,019 rows each, with 287 and 208 rises) |
| Cross-validation folds | 3 blocks of weeks | 3 groups of dyads within the single training week |
| Features | 24 | 16, because the 8 history and change columns (including both tone-change features) are empty in the first week and were dropped |
| Dyad selection weeks | All within training | The test week was also used to select the dyads |

### 4.3 Spark MLlib Pipeline and Hyperparameter Tuning

Each model consists of four stages [5], an `Imputer`, which replaces the missing values with the training median,
a `VectorAssembler` that collects the features in a vector, a `StandardScaler` that centers and normalizes them, and the classifier, which is the last stage. Three classifiers from Spark MLlib [3], namely `LogisticRegression`, `RandomForestClassifier` and `GBTClassifier` (with 40 boosting iterations), have been used. As sharp rises are the minority class, all the classifiers were supplied with class weights via `weightCol`, 3.517 for rise rows and 0.583 for all other rows, hence giving equal weight to both classes.

The hyperparameters have been tuned using `CrossValidator` and `ParamGridBuilder` [4], with four points in the grid fitted in parallel. The grids were kept relatively small due to restrictions on computational resources available in the Free Edition. `LogisticRegression` was tuned with respect to `regParam` ∈ {0.001, 0.01, 0.1} and `elasticNetParam` ∈ {0, 0.5}. Random forest was tuned for `numTrees` ∈ {50, 100} and `maxDepth` ∈ {5, 8}. Gradient-boosted trees were tuned with respect to `maxDepth` ∈ {3, 5} and `stepSize` ∈ {0.05, 0.1}.

The PR AUC metric was used to evaluate each of the models by MLlib's `BinaryClassificationEvaluator`. PR AUC is a measure of how well the model is capable of ordering the true spikes among all the remaining dyad-weeks. This metric is preferable to ROC AUC in case there is an imbalance between classes [7]. A completely random ranking would get a PR AUC equal to the proportion of positive examples. The final model selection was made based on the score of the cross-validation alone, and the test week was then evaluated only once. We used a persistence model as a baseline, assuming the next week to be identical to the current week.

### 4.4 Model Evaluation Results

**Table 4.2.** Results from the test-week for 2,019 dyad-weeks with 208 spikes. A randomly generated ranking yields 0.103.
"Flagged" is the number of dyad-weeks flagged as rising, while "Caught" is the number of actual spikes among the flagged dyad-weeks.

| Model | CV PR AUC | Test PR AUC | Precision | Recall | F1 | Flagged / caught |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Persistence baseline | N/A | 0.117 | 0.111 | 0.063 | 0.080 | 117 / 13 |
| Logistic regression | 0.225 | **0.226** | **0.142** | **0.591** | **0.229** | 868 / 123 |
| Random forest (selected) | **0.262** | 0.160 | 0.121 | 0.370 | 0.183 | 634 / 77 |
| Gradient-boosted trees | 0.241 | 0.160 | 0.124 | 0.438 | 0.193 | 735 / 91 |

![Figure 4.1](figures/m4/fig_m4_pr_auc.png)

**Figure 4.1.** Cross-validation and test PR AUC by model.

**Baseline comparison.** All three models have better performance than both the persistence baseline and random ranking.
Logistic regression gives the best test PR AUC equal to 0.226, which is about 2.2 times a random ranking,
while the persistence baseline slightly outperforms the random ranking with PR AUC of 0.117.

**Cross-validation vs. test results.** The model with the best cross-validation score, random forest (0.262), was chosen.
However, its test result was lower (0.160) compared to logistic regression. Having just one training week,
cross-validation can only assess generalization within this week and not to a new week. The tree-based models
overfitted to patterns specific to the training week (14.2% rises) that were not present in the test week (10.3%).
We kept random forest as the chosen model, because switching to logistic regression based on the test result would make
the test week the selection set.

**Precision and Recall.** Using logistic regression, 43% of all dyad-weeks are marked as possible increases in order to identify 59% of all true increases with a precision of 14.2%. Therefore, the output of the algorithm is best used for ordering the dyads to be watched and not as an alarm system. By default, the 0.5 threshold is used and has not been optimized, and due to the class weights the scores are not true probabilities.

**Feature Importance.** Tone is one of the top five features in all of the models built. In logistic regression, `tone_mean` has the largest
weight (−0.588), which is in agreement with our hypothesis. If the tone of communication
is low this week, the probability that a rise will happen next week increases. Random forest ranks `tone_mean` as
third feature, while the fifth feature in gradient-boosted trees is `tone_wmean`. Having a high conflict count this week
decreases the predicted risk (−0.432) since a busy dyad has a higher threshold to reach in order to pass it.


### 4.5 Extended Analyses (Above and Beyond)

**Lead and Lag Correlation.** We looked for correlations between the change in each dyad’s news sentiment in week *t* and the change in its log material conflict in week *t* + *k* (Figure 4.2). We did this with changes rather than levels, as levels have long-term dynamics, drift slowly, and look correlated at any lag. The lag +1 should be negative if news sentiment is leading conflict. It is not. There is a negative relationship between news sentiment and conflict in the same week (*r* = −0.22, 3,299 pairs),
but there is a positive correlation one week later (+0.14), which is the opposite of the hypothesis. With only three weeks of data, offsets −1 to +1 are the only ones with a sample, made up of single pairs of weeks.

![Figure 4.2](figures/m4/fig_m4_lead_lag.png)

**Figure 4.2.** Lead and lag correlation between the change in news sentiment in week *t* and the change in conflict in week *t* + *k*.

**Event Backtesting.** Table 4.3 shows the five dyads with the largest conflict increases into the third week,
and the score the model gave each of them one week ahead.

**Table 4.3.** Backtest of the five largest increases in the test period.

| Dyad | Tone (week 1 → week 2) | Conflict events (week 2 → week 3) | `p_rise` (week 2) | Flagged |
| --- | --- | --- | ---: | --- |
| Indonesia and Singapore | +1.62 → −2.61 (dropped) | 5 → 50 | 0.594 | Yes |
| Rwanda and Uganda | +5.53 → +0.91 (dropped) | 2 → 46 | 0.467 | No |
| Australia and United Kingdom | −0.98 → +0.39 (rose) | 12 → 98 | 0.382 | No |
| China and North Korea | −2.56 → −0.22 (rose) | 10 → 55 | 0.335 | No |
| Guatemala and United States | −2.72 → −4.69 (dropped) | 51 → 85 | 0.128 | No |

There were tone decreases prior to three out of the five increases in the test period, meaning that the tone was not a reliable predictor by itself. The two highest predictions in our model were achieved for the two greatest tone decreases (Indonesia and Singapore, and Rwanda and Uganda), yet only the first of them passed the 0.5 mark.

**Learning curve analysis**. In order to analyse the learning curves, we retrained the chosen model using from 10% to 100%
of training samples. The training PR AUC decreased from 0.92 to 0.40, as the forest became unable to memorize the samples,
while test PR AUC did not change significantly within the 0.16 to 0.18 range. Adding more dyads from the same week makes no difference,
which means that the feature set is limiting.

**Research Question.** This sample fails to support the hypothesis that a decline in tone is a predictor for an abrupt increase in conflict the next week, but it doesn’t give enough evidence to prove or disprove it because the tone change variables weren’t available. The sample shows, however, that the tone value is helpful in ranking next week’s increases and that the tone goes along with conflict, not before it. An adequate test needs a year-long run with about 50 weeks and the tone change variables.

### 4.6 Limitations

- **Single month of data.** With one training week and one test week, the scores could differ on another week.
- **Media coverage rather than events.** GDELT counts news reports [1], so a rise may reflect more coverage, and
  violent stories are both negative in tone and coded as conflict.
- **Label thresholds.** Thresholds other than 1.5 times and +3 events would change the results.
- **Reporting delay.** A week's data is only complete after the recency window (Section 3.2.3), so a live system would
  have to predict a few days into the following week.

#### Sources Cited in This Section

<!-- Numbered for this section only. Member 5 merges them into the report's References. -->

[1] GDELT Project, *GDELT 1.0 Event Database: Data Format Codebook*. http://data.gdeltproject.org/documentation/GDELT-Data_Format_Codebook.pdf

[2] P. A. Schrodt, *CAMEO: Conflict and Mediation Event Observations, Event and Actor Codebook*, version 1.1b3, 2012. http://data.gdeltproject.org/documentation/CAMEO.Manual.1.1b3.pdf

[3] Apache Spark, "Classification and regression," MLlib guide. https://spark.apache.org/docs/latest/ml-classification-regression.html

[4] Apache Spark, "ML Tuning: model selection and hyperparameter tuning," MLlib guide. https://spark.apache.org/docs/latest/ml-tuning.html

[5] Apache Spark, "ML Pipelines," MLlib guide. https://spark.apache.org/docs/latest/ml-pipeline.html

[6] Apache Spark, "pyspark.ml.tuning.CrossValidator," PySpark API reference. https://spark.apache.org/docs/latest/api/python/reference/api/pyspark.ml.tuning.CrossValidator.html

[7] T. Saito and M. Rehmsmeier, "The precision-recall plot is more informative than the ROC plot when evaluating binary classifiers on imbalanced datasets," *PLoS ONE*, vol. 10, no. 3, e0118432, 2015.

[8] C. Bergmeir and J. M. Benítez, "On the use of cross-validation for time series predictor evaluation," *Information Sciences*, vol. 191, pp. 192–213, 2012.
