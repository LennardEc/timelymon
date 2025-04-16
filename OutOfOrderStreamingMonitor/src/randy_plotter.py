import pandas as pd
import matplotlib.pyplot as plt
import numpy as np


def get_unique_tools(dataframe):
  return dataframe['tool'].unique().tolist()

def get_unique_workers(dataframe):
  return dataframe['worker'].unique().tolist()

def get_unique_traces(dataframe):
  return dataframe['trace'].unique().tolist()

def get_unique_fv(dataframe):
  return dataframe['fv'].unique().tolist()

def get_unique_nums(dataframe):
  return dataframe['num'].unique().tolist()

def get_unique_ops(dataframe):
  return dataframe['ops'].unique().tolist()

def load_data():
  names = ["trace", "ops", "fv", "num", "tool", "worker", "avg"]
  data_types = {'trace': 'int', 'ops': 'int', 'fv': 'int', 'num': 'int','tool': 'str', 'worker': 'int', 'avg': 'int'}
  df = pd.read_csv('untitled', names=names, dtype=data_types)
  return df

def print_time_ops(trace, fvs, df):
  filtered_df = df[(df['trace'] == trace) & (df['fv'] == fvs)]

  points = {}
  trend_lines = {}

  # group on: ops, tool and worker
  for tool in get_unique_tools(filtered_df):
    tool_df = filtered_df[(filtered_df['tool'] == tool)]
    points[tool] = {}
    trend_lines[tool] = {}

    for i in get_unique_workers(tool_df):
      tool_df_i = tool_df[(tool_df['worker'] == i)]
      num_ops = get_unique_ops(tool_df_i)
      points[tool][i] = {}
      trend_lines[tool][i] = {}

      for ops in num_ops:
        points[tool][i][ops] = {}
        trend_lines[tool][i][ops] = {}
        tool_df_i_op = tool_df_i[(tool_df_i['ops']==ops)]
        avg = tool_df_i_op['avg'].mean()
        tmp_points = tool_df_i_op['avg'].to_list()

        points[tool][i][ops] = tmp_points
        trend_lines[tool][i][ops] = avg


  operators = get_unique_ops(df)

  x_vals = sorted(operators)
  xi = sorted(operators)
  plt.figure()
  plt.xticks(xi)
  plt.xlabel('operators')
  plt.ylabel('nano-secs')

  colors = ['b', 'g', 'r', 'y', 'k', 'w', 'c', 'm']
  line_style = ['-', '--','-.',':']
  symbol = ['.', ',', 'o', 'v', '^', '<', '>', '1', '2', '3', '4', 's', 'p', '*', 'h', 'H', '+', 'x', 'D', 'd', '|', '_']

  # get points
  x_axis_label = get_unique_ops(df).sort()

  in_legend = []

  off_set = 0
  for (i, tool) in zip(range(0,len(points)), sorted(points.keys())):
    for (j,w) in zip(range(0 + off_set, len(points[tool]) + off_set), points[tool]):
      for op in sorted(points[tool][w]):
        vals = points[tool][w][op]
        legend_hash = colors[i] + symbol[j]
        if legend_hash in in_legend:
          plt.scatter(x=np.full(len(vals), op), y=vals, c=[colors[i]], marker=symbol[j])
        else:
          in_legend.append(legend_hash)
          plt.scatter(x=np.full(len(vals), op), y=vals, c=[colors[i]], marker=symbol[j], label=tool + " " + str(w))
    off_set += len(points[tool])

    #avg lines
    off_set = 0
    for (i, tool) in zip(range(0,len(trend_lines)), sorted(trend_lines.keys())):
      for (j,w) in zip(range(0 + off_set, len(trend_lines[tool]) + off_set), trend_lines[tool]):
        tmp = []
        for op in sorted(trend_lines[tool][w]):
          tmp.append(trend_lines[tool][w][op])
        plt.plot(x_vals, tmp, color=colors[i], marker=symbol[j])
    off_set += len(trend_lines[tool])


  plt.legend()
  plt.show()

df = load_data()

# example call
print_time_ops(100, 4, df)
