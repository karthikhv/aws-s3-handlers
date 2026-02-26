'use client';

import React from 'react';
import { motion } from 'framer-motion';

interface TimelineItemProps {
  date: string;
  title: string;
  company: string;
  description: string[];
  isLast?: boolean;
}

/**
 * TimelineItem Component
 * Vertical timeline element for experience section
 */
const TimelineItem: React.FC<TimelineItemProps> = ({
  date,
  title,
  company,
  description,
  isLast = false,
}) => {
  const itemVariants = {
    hidden: { opacity: 0, x: -20 },
    visible: { opacity: 1, x: 0, transition: { duration: 0.6 } },
  };

  return (
    <motion.div
      className={`relative pl-8 md:pl-12 pb-12 ${!isLast && 'before:content-[\'\'] before:absolute before:left-3 before:md:left-[22px] before:top-2 before:w-1 before:md:w-2 before:h-[calc(100%+2rem)] before:bg-dark-border'}`}
      initial="hidden"
      whileInView="visible"
      viewport={{ once: true }}
      variants={itemVariants}
    >
      {/* Timeline dot */}
      <div className="absolute left-1 md:left-4 top-1 w-3 h-3 md:w-4 md:h-4 bg-light-text rounded-full"></div>

      {/* Content */}
      <div className="bg-dark-surface border border-dark-border rounded p-6">
        <time className="text-sm font-semibold text-light-muted uppercase tracking-wide">
          {date}
        </time>
        <h4 className="text-lg md:text-xl font-bold text-light-text mt-2">{title}</h4>
        <p className="text-sm text-light-muted font-semibold mt-1">{company}</p>

        {description.length > 0 && (
          <ul className="mt-4 space-y-2 text-sm text-light-muted">
            {description.map((item, i) => (
              <li key={i} className="flex items-start">
                <span className="mr-3 mt-1">→</span>
                <span>{item}</span>
              </li>
            ))}
          </ul>
        )}
      </div>
    </motion.div>
  );
};

export default TimelineItem;
