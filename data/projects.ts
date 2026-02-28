export interface Project {
  title: string;
  description: string;
  tech: string[];
  githubUrl: string;
}

const projects: Project[] = [
  {
    title: 'aws-s3-handlers',
    description: 'Lightweight library for AWS S3 interactions.',
    tech: ['Node.js', 'AWS', 'TypeScript'],
    githubUrl: 'https://github.com/karthikhv/aws-s3-handlers',
  },
  {
    title: 'proof-of-talk',
    description: 'Prototype for a decentralized proof-of-talk system.',
    tech: ['React', 'Blockchain', 'Node.js'],
    githubUrl: 'https://github.com/karthikhv/proof-of-talk',
  },
  {
    title: 'smarttab-toolkit',
    description: 'Chrome extension to manage tabs efficiently.',
    tech: ['Chrome', 'JavaScript'],
    githubUrl: 'https://github.com/karthikhv/smarttab-toolkit',
  },
  {
    title: 'smarttab-toolkit-privacy',
    description: 'Privacy-focused version of SmartTab Toolkit.',
    tech: ['Chrome', 'JavaScript'],
    githubUrl: 'https://github.com/karthikhv/smarttab-toolkit-privacy',
  },
  {
    title: 'emotional-state-assessor',
    description: 'Tool for analyzing emotional states.',
    tech: ['Python', 'Machine Learning'],
    githubUrl: 'https://github.com/karthikhv/emotional-state-assessor',
  },
  {
    title: 'dbt-cloud',
    description: 'Data transformation pipelines using dbt Cloud.',
    tech: ['dbt', 'SQL', 'Python'],
    githubUrl: 'https://github.com/karthikhv/dbt-cloud',
  },
  {
    title: 'Shopify-Sales-Funnel-Dashboard-in-Power-BI',
    description: 'Power BI dashboard for Shopify sales funnel.',
    tech: ['Power BI', 'DAX'],
    githubUrl: 'https://github.com/karthikhv/Shopify-Sales-Funnel-Dashboard-in-Power-BI',
  },
  {
    title: 'IMDB-Top-movies',
    description: 'Analysis of top movies from IMDB dataset.',
    tech: ['Python', 'Pandas'],
    githubUrl: 'https://github.com/karthikhv/IMDB-Top-movies',
  },
  {
    title: 'ai-gdp-predictor',
    description: 'AI model for GDP prediction.',
    tech: ['Python', 'TensorFlow'],
    githubUrl: 'https://github.com/karthikhv/ai-gdp-predictor',
  },
  {
    title: 'salary-predictor',
    description: 'Machine learning model for salary prediction.',
    tech: ['Python', 'scikit-learn'],
    githubUrl: 'https://github.com/karthikhv/salary-predictor',
  },
  {
    title: 'data-pipeline',
    description: 'ETL data pipeline project.',
    tech: ['Python', 'Airflow'],
    githubUrl: 'https://github.com/karthikhv/data-pipeline',
  },
  {
    title: 'ideathon2k24_AR',
    description: 'AR experience from Ideathon 2024.',
    tech: ['AR', 'JavaScript'],
    githubUrl: 'https://github.com/karthikhv/ideathon2k24_AR',
  },
  {
    title: 'timemachine',
    description: 'Time travel themed project.',
    tech: ['Python'],
    githubUrl: 'https://github.com/karthikhv/timemachine',
  },
  {
    title: 'Admission-predict',
    description: 'Predict college admissions.',
    tech: ['Python', 'Machine Learning'],
    githubUrl: 'https://github.com/karthikhv/Admission-predict',
  },
  {
    title: 'Job-trendofDS',
    description: 'Data science job trend analysis.',
    tech: ['Python', 'Pandas'],
    githubUrl: 'https://github.com/karthikhv/Job-trendofDS',
  },
  {
    title: 'spotify',
    description: 'Spotify data analysis project.',
    tech: ['Python', 'APIs'],
    githubUrl: 'https://github.com/karthikhv/spotify',
  },
];

export default projects;
