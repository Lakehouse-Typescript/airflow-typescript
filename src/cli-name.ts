const invokedName = process.argv[1]?.split(/[\\/]/).pop();
export const cliName = invokedName === 'airflow-ts' || invokedName === 'airflow-typescript'
  ? invokedName
  : 'airflow';
