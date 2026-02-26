'use client';

import React from 'react';
import { motion } from 'framer-motion';
import SkillGrid, { SkillCategory } from '../ui/SkillGrid';

/**
 * About Section
 * Bio, tech stack grid layout
 */
const AboutSection: React.FC = () => {
  const containerVariants = {
    hidden: { opacity: 0 },
    visible: {
      opacity: 1,
      transition: { staggerChildren: 0.1, delayChildren: 0.2 },
    },
  };

  const itemVariants = {
    hidden: { opacity: 0, y: 20 },
    visible: {
      opacity: 1,
      y: 0,
      transition: { duration: 0.6 },
    },
  };

  const webDev = [
    'JavaScript (ES6+)',
    'TypeScript',
    'React.js & Redux',
    'Next.js',
    'HTML / CSS / SCSS',
    'WordPress / Shopify',
    'Git & Version Control',
  ];

  const dataScience = [
    'Python (Pandas, NumPy, Keras, scikit-learn)',
    'SQL / Spark SQL',
    'Apache Spark',
    'Airflow',
    'Kafka',
    'AWS (S3, ECS, EMR)',
    'Snowflake',
    'Power BI / Tableau',
    'Azure Synapse',
    'Excel Advanced',
  ];

  return (
    <section id="about" className="py-20 md:py-32 border-t border-dark-border">
      <motion.div
        className="container-max"
        initial="hidden"
        whileInView="visible"
        viewport={{ once: true, margin: '-100px' }}
        variants={containerVariants}
      >
        {/* Section Header */}
        <motion.div variants={itemVariants} className="mb-16 md:mb-24">
          <p className="section-number">01. About Me</p>
          <h2 className="section-title">Who I Am</h2>
        </motion.div>

        {/* Bio */}
        <motion.div
          className="max-w-4xl mb-16 md:mb-24 space-y-4"
          variants={itemVariants}
        >
          <p className="text-light-muted leading-relaxed text-base md:text-lg">
            Hello! My name is Karthik Hollenakoppa Veerabhadrappa and I'm a Data Analyst and Web Developer based in Berlin, Germany.
          </p>
          <p className="text-light-muted leading-relaxed text-base md:text-lg">
            I started my journey at a startup building custom websites, Shopify stores, and e-commerce platforms. Over time, I transitioned into data engineering and analytics, where I now specialize in scalable ETL/ELT pipelines, ML-ready data platforms, and real-time ingestion systems.
          </p>
          <p className="text-light-muted leading-relaxed text-base md:text-lg">
            Currently pursuing <span className="font-semibold text-light-text">M.Sc. in Data Science</span> at University of Europe for Applied Sciences (2025–2026).
          </p>
          <p className="text-light-muted leading-relaxed text-base md:text-lg">
            I enjoy building intelligent systems that support AI, product analytics, and business decision-making.
          </p>
        </motion.div>

        {/* Tech Stack Grid */}
        <motion.div variants={itemVariants}>
          <h3 className="text-lg md:text-2xl font-bold text-light-text mb-8 md:mb-12">
            Tech Stack
          </h3>
          <SkillGrid columns={2}>
            <SkillCategory title="Web Development" items={webDev} />
            <SkillCategory title="Data Science & Engineering" items={dataScience} />
          </SkillGrid>
        </motion.div>
      </motion.div>
    </section>
  );
};

export default AboutSection;
